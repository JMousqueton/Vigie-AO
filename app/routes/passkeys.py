"""
Passkeys (WebAuthn) : enregistrement depuis le profil, connexion sans mot de passe.

- Credentials « discoverable » (resident key) + vérification utilisateur obligatoire
  (biométrie / PIN) : une passkey vaut donc possession + vérification.
- Le mot de passe reste disponible : aucune passkey n'est requise.
- Les challenges sont stockés dans la session signée, à usage unique, valides 5 minutes.
"""
import json
import time
from urllib.parse import urlparse

from flask import (
    Blueprint, Response, current_app, flash, jsonify, redirect, request, session, url_for,
)
from flask_babel import gettext as _
from flask_login import current_user, login_required, login_user
from sqlalchemy.exc import IntegrityError
from webauthn import (
    base64url_to_bytes, generate_authentication_options, generate_registration_options,
    options_to_json, verify_authentication_response, verify_registration_response,
)
from webauthn.helpers import bytes_to_base64url
from webauthn.helpers.structs import (
    AuthenticatorSelectionCriteria, PublicKeyCredentialDescriptor,
    ResidentKeyRequirement, UserVerificationRequirement,
)

from app import db, limiter
from app.models import Passkey, User
from app.routes.auth import safe_next_url
from app.utils import utc_now

passkeys_bp = Blueprint('passkeys', __name__)

CHALLENGE_TTL = 300      # secondes
MAX_PASSKEYS = 10        # par utilisateur


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _rp_id() -> str:
    return current_app.config.get('WEBAUTHN_RP_ID') or urlparse(request.host_url).hostname


def _origin() -> str:
    return (current_app.config.get('WEBAUTHN_ORIGIN') or request.host_url).rstrip('/')


def _store_challenge(kind: str, challenge: bytes) -> None:
    session[f'webauthn_{kind}'] = {'c': bytes_to_base64url(challenge), 't': int(time.time())}


def _pop_challenge(kind: str) -> bytes | None:
    data = session.pop(f'webauthn_{kind}', None)
    if not data or time.time() - data.get('t', 0) > CHALLENGE_TTL:
        return None
    return base64url_to_bytes(data['c'])


def _json_error(message: str, status: int = 400):
    return jsonify(error=message), status


def _options_response(options) -> Response:
    return Response(options_to_json(options), mimetype='application/json')


# ─── Enregistrement (utilisateur connecté) ────────────────────────────────────

@passkeys_bp.route('/register/options', methods=['POST'])
@login_required
def register_options():
    if len(current_user.passkeys) >= MAX_PASSKEYS:
        return _json_error(_('Nombre maximal de passkeys atteint.'), 400)

    options = generate_registration_options(
        rp_id=_rp_id(),
        rp_name=current_app.config.get('WEBAUTHN_RP_NAME', 'Vigie AO'),
        user_id=str(current_user.id).encode(),
        user_name=current_user.email,
        user_display_name=current_user.full_name,
        authenticator_selection=AuthenticatorSelectionCriteria(
            resident_key=ResidentKeyRequirement.REQUIRED,
            user_verification=UserVerificationRequirement.REQUIRED,
        ),
        exclude_credentials=[
            PublicKeyCredentialDescriptor(id=base64url_to_bytes(p.credential_id))
            for p in current_user.passkeys
        ],
    )
    _store_challenge('reg', options.challenge)
    return _options_response(options)


@passkeys_bp.route('/register/verify', methods=['POST'])
@login_required
def register_verify():
    body = request.get_json(silent=True) or {}
    credential = body.get('credential')
    challenge = _pop_challenge('reg')
    if not credential or challenge is None:
        return _json_error(_('Demande expirée, veuillez réessayer.'))

    try:
        verified = verify_registration_response(
            credential=credential,
            expected_challenge=challenge,
            expected_rp_id=_rp_id(),
            expected_origin=_origin(),
            require_user_verification=True,
        )
    except Exception as exc:
        current_app.logger.warning("Passkey : enregistrement refusé pour %s : %s", current_user.email, exc)
        return _json_error(_("La passkey n'a pas pu être vérifiée."))

    transports = (credential.get('response') or {}).get('transports') or []
    name = (body.get('name') or '').strip()[:80] or 'Passkey'
    db.session.add(Passkey(
        user_id=current_user.id,
        credential_id=bytes_to_base64url(verified.credential_id),
        public_key=verified.credential_public_key,
        sign_count=verified.sign_count,
        name=name,
        transports=json.dumps(transports) if transports else None,
    ))
    try:
        db.session.commit()
    except IntegrityError:
        db.session.rollback()
        return _json_error(_('Cette passkey est déjà enregistrée.'), 409)

    current_app.logger.info("Passkey ajoutée : %s (%s)", current_user.email, name)
    flash(_('Passkey ajoutée.'), 'success')
    return jsonify(ok=True)


@passkeys_bp.route('/<int:passkey_id>/delete', methods=['POST'])
@login_required
def delete(passkey_id):
    passkey = db.session.get(Passkey, passkey_id)
    if passkey is None or passkey.user_id != current_user.id:
        flash(_('Passkey introuvable.'), 'danger')
    else:
        db.session.delete(passkey)
        db.session.commit()
        current_app.logger.info("Passkey supprimée : %s (%s)", current_user.email, passkey.name)
        flash(_('Passkey supprimée.'), 'success')
    return redirect(url_for('auth.profile'))


# ─── Connexion (public) ───────────────────────────────────────────────────────

@passkeys_bp.route('/login/options', methods=['POST'])
@limiter.limit('20 per minute')
def login_options():
    # Pas de allow_credentials : le navigateur propose les passkeys du site (pas d'énumération d'emails)
    options = generate_authentication_options(
        rp_id=_rp_id(),
        user_verification=UserVerificationRequirement.REQUIRED,
    )
    _store_challenge('auth', options.challenge)
    return _options_response(options)


@passkeys_bp.route('/login/verify', methods=['POST'])
@limiter.limit('20 per minute')
def login_verify():
    body = request.get_json(silent=True) or {}
    credential = body.get('credential')
    challenge = _pop_challenge('auth')
    generic = _json_error(_('Connexion par passkey impossible.'), 401)
    if not isinstance(credential, dict) or challenge is None:
        return generic

    passkey = Passkey.query.filter_by(credential_id=str(credential.get('id') or '')).first()
    if passkey is None:
        return generic

    try:
        verified = verify_authentication_response(
            credential=credential,
            expected_challenge=challenge,
            expected_rp_id=_rp_id(),
            expected_origin=_origin(),
            credential_public_key=passkey.public_key,
            credential_current_sign_count=passkey.sign_count,
            require_user_verification=True,
        )
    except Exception as exc:
        current_app.logger.warning("Passkey : connexion refusée (%s) : %s", passkey.user.email, exc)
        return generic

    # Le user handle renvoyé par l'authentificateur doit désigner le propriétaire du credential
    handle = (credential.get('response') or {}).get('userHandle')
    if handle and base64url_to_bytes(handle) != str(passkey.user_id).encode():
        return generic

    user = passkey.user
    if not user.is_active:
        return _json_error(_("Votre compte est en attente d'activation. Vérifiez vos emails."), 403)

    passkey.sign_count = verified.new_sign_count
    passkey.last_used_at = utc_now()
    user.last_login = utc_now()
    db.session.commit()

    login_user(user, remember=bool(body.get('remember')))
    current_app.logger.info("Connexion par passkey : %s", user.email)
    return jsonify(ok=True, redirect=safe_next_url(body.get('next')) or url_for('main.dashboard'))
