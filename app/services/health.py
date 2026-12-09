"""
Surveillance de la santé des sources (BOAMP, TED, PLACE_ES).

Les clients API avalent les erreurs HTTP (log + liste vide) : un job de refresh
« réussit » donc même quand l'API est en panne ou a changé de format. Ce module
collecte ces erreurs pendant un job (`start` / `note_error` / `finish`), compte
les échecs consécutifs par source (persistés dans AppConfig) et prévient les
admins par email quand le seuil est atteint — puis quand la source revient.

Un job est en échec si : une exception l'a interrompu, OU des erreurs ont été
signalées ET aucun enregistrement n'a été récupéré.
"""
import json
import logging
import threading

from app.utils import utc_now

logger = logging.getLogger(__name__)

DEFAULT_THRESHOLD = 3  # échecs consécutifs avant alerte (≈ 12 h avec un refresh toutes les 4 h)
_MAX_ERRORS = 10

_lock = threading.Lock()
_errors: dict[str, list[str]] = {}


# ─── Collecte pendant un job ─────────────────────────────────────────────────

def start(source: str) -> None:
    """À appeler au début d'un job de refresh : remet à zéro les erreurs collectées."""
    with _lock:
        _errors[source] = []


def note_error(source: str, message) -> None:
    """Signalé par les clients API quand un appel échoue (thread-safe, sans accès base)."""
    with _lock:
        errs = _errors.setdefault(source, [])
        if len(errs) < _MAX_ERRORS:
            errs.append(str(message)[:300])


def _pop_errors(source: str) -> list[str]:
    with _lock:
        return _errors.pop(source, [])


# ─── État persistant ─────────────────────────────────────────────────────────

def _key(source: str) -> str:
    return f'health_{source}'


def get_state(source: str) -> dict:
    from app.models import AppConfig
    row = AppConfig.query.filter_by(key=_key(source)).first()
    base = {
        'consecutive_failures': 0, 'last_success': None, 'last_failure': None,
        'last_error': None, 'last_warning': None, 'alerted': False,
    }
    if row:
        try:
            base.update(json.loads(row.value))
        except ValueError:
            pass
    return base


def _save_state(source: str, state: dict) -> None:
    from app import db
    from app.models import AppConfig
    row = AppConfig.query.filter_by(key=_key(source)).first()
    value = json.dumps(state, ensure_ascii=False)
    if row:
        row.value = value
        row.updated_at = utc_now()
    else:
        db.session.add(AppConfig(key=_key(source), value=value))
    db.session.commit()


# ─── Alertes ─────────────────────────────────────────────────────────────────

def _notify_admins(subject: str, body: str) -> bool:
    from flask_mail import Message
    from app import mail
    from app.models import User
    recipients = [u.email for u in User.query.filter_by(role='ADMIN', is_active=True).all()]
    if not recipients:
        logger.warning("Santé des sources : aucun admin actif à prévenir (%s).", subject)
        return False
    try:
        mail.send(Message(subject=subject, recipients=recipients, body=body))
        return True
    except Exception as exc:
        logger.error("Santé des sources : envoi de l'alerte impossible : %s", exc)
        return False


def _threshold() -> int:
    from flask import current_app
    return int(current_app.config.get('HEALTH_ALERT_THRESHOLD', DEFAULT_THRESHOLD))


# ─── Fin de job ──────────────────────────────────────────────────────────────

def finish(source: str, n_records: int, exc: Exception | None = None) -> dict:
    """
    À appeler en fin de job (dans un contexte applicatif). Met à jour l'état de
    la source et envoie les alertes si nécessaire. Retourne l'état enregistré.
    """
    errors = _pop_errors(source)
    failed = exc is not None or (bool(errors) and n_records == 0)
    state = get_state(source)
    now = utc_now().isoformat(timespec='seconds')

    if failed:
        state['consecutive_failures'] += 1
        state['last_failure'] = now
        state['last_error'] = str(exc) if exc is not None else errors[-1]
        logger.warning("Source %s en échec (%d consécutif(s)) : %s",
                       source, state['consecutive_failures'], state['last_error'])
        if state['consecutive_failures'] >= _threshold() and not state['alerted']:
            sent = _notify_admins(
                f'[Vigie AO] Source {source} en panne',
                f"La source {source} a échoué {state['consecutive_failures']} fois de suite.\n\n"
                f"Dernière erreur : {state['last_error']}\n"
                f"Dernier succès : {state['last_success'] or 'jamais'}\n\n"
                "Les nouveaux avis de cette source ne sont plus collectés. "
                "Consultez les logs (logs/app.log) : l'API a peut-être changé de format.",
            )
            state['alerted'] = sent  # si l'envoi échoue, on réessaiera au prochain échec
    else:
        was_alerted = state['alerted']
        state['consecutive_failures'] = 0
        state['last_success'] = now
        state['last_warning'] = errors[-1] if errors else None
        state['alerted'] = False
        if was_alerted:
            _notify_admins(
                f'[Vigie AO] Source {source} rétablie',
                f"La source {source} fonctionne de nouveau ({n_records} enregistrement(s) récupéré(s)).",
            )

    _save_state(source, state)
    return state
