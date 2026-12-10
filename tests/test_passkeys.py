"""Passkeys (WebAuthn) : un authentificateur logiciel passe par la vraie vérification de py_webauthn."""
import hashlib
import json
import os
import struct

import cbor2
import pytest
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec

from app import bcrypt, db
from app.models import Passkey, User
from webauthn.helpers import base64url_to_bytes, bytes_to_base64url

ORIGIN = 'http://localhost'
RP_ID = 'localhost'


class SoftAuthenticator:
    """Authentificateur ES256, attestation « none », UP+UV."""

    def __init__(self, user_handle=None):
        self.key = ec.generate_private_key(ec.SECP256R1())
        self.cred_id = os.urandom(32)
        self.sign_count = 0
        self.user_handle = user_handle

    def _cose_key(self):
        nums = self.key.public_key().public_numbers()
        return cbor2.dumps({1: 2, 3: -7, -1: 1,
                            -2: nums.x.to_bytes(32, 'big'), -3: nums.y.to_bytes(32, 'big')})

    @staticmethod
    def _client_data(kind, challenge_b64u):
        return json.dumps({'type': kind, 'challenge': challenge_b64u, 'origin': ORIGIN,
                           'crossOrigin': False}).encode()

    def create(self, challenge_b64u):
        client_data = self._client_data('webauthn.create', challenge_b64u)
        auth_data = (hashlib.sha256(RP_ID.encode()).digest() + bytes([0x45])
                     + struct.pack('>I', self.sign_count) + bytes(16)
                     + struct.pack('>H', len(self.cred_id)) + self.cred_id + self._cose_key())
        att = cbor2.dumps({'fmt': 'none', 'attStmt': {}, 'authData': auth_data})
        cid = bytes_to_base64url(self.cred_id)
        return {'id': cid, 'rawId': cid, 'type': 'public-key', 'clientExtensionResults': {},
                'response': {'clientDataJSON': bytes_to_base64url(client_data),
                             'attestationObject': bytes_to_base64url(att),
                             'transports': ['internal']}}

    def get(self, challenge_b64u, key=None):
        self.sign_count += 1
        client_data = self._client_data('webauthn.get', challenge_b64u)
        auth_data = (hashlib.sha256(RP_ID.encode()).digest() + bytes([0x05])
                     + struct.pack('>I', self.sign_count))
        sig = (key or self.key).sign(
            auth_data + hashlib.sha256(client_data).digest(), ec.ECDSA(hashes.SHA256()))
        cid = bytes_to_base64url(self.cred_id)
        handle = self.user_handle
        return {'id': cid, 'rawId': cid, 'type': 'public-key', 'clientExtensionResults': {},
                'response': {'clientDataJSON': bytes_to_base64url(client_data),
                             'authenticatorData': bytes_to_base64url(auth_data),
                             'signature': bytes_to_base64url(sig),
                             'userHandle': bytes_to_base64url(handle) if handle else None}}


def _make_user(email='ana@example.com', active=True):
    user = User(prenom='Ana', nom='TEST', email=email, role='USER', is_active=active,
                email_confirmed=active,
                password_hash=bcrypt.generate_password_hash('Passw0rdTest').decode())
    db.session.add(user)
    db.session.commit()
    return user


def _password_login(client, email='ana@example.com'):
    r = client.post('/auth/login', data={'email': email, 'password': 'Passw0rdTest'})
    assert r.status_code == 302


def _register(client, auth, name='Laptop'):
    opts = client.post('/passkeys/register/options').get_json()
    return client.post('/passkeys/register/verify',
                       json={'name': name, 'credential': auth.create(opts['challenge'])})


def _login_with(client, auth, **extra):
    opts = client.post('/passkeys/login/options').get_json()
    assert 'allowCredentials' not in opts or not opts['allowCredentials']
    return client.post('/passkeys/login/verify',
                       json={'credential': auth.get(opts['challenge']), **extra})


@pytest.fixture()
def user(app):
    return _make_user()


def test_register_then_login_with_passkey(app, client, user):
    auth = SoftAuthenticator(user_handle=str(user.id).encode())
    _password_login(client)
    assert _register(client, auth).get_json() == {'ok': True}
    pk = Passkey.query.one()
    assert pk.user_id == user.id and pk.name == 'Laptop' and pk.transports == '["internal"]'

    fresh = app.test_client()
    assert fresh.get('/auth/profile').status_code == 302          # pas connecté
    r = _login_with(fresh, auth, next='/auth/profile')
    assert r.status_code == 200 and r.get_json()['redirect'] == '/auth/profile'
    assert fresh.get('/auth/profile').status_code == 200          # session ouverte
    pk = Passkey.query.one()
    assert pk.sign_count == 1 and pk.last_used_at is not None
    assert db.session.get(User, user.id).last_login is not None


def test_login_next_cannot_redirect_off_site(app, client, user):
    auth = SoftAuthenticator()
    _password_login(client)
    _register(client, auth)
    r = _login_with(app.test_client(), auth, next='https://evil.example/phish')
    assert r.get_json()['redirect'] == '/dashboard'


def test_challenge_is_single_use(app, client, user):
    auth = SoftAuthenticator()
    _password_login(client)
    _register(client, auth)
    fresh = app.test_client()
    opts = fresh.post('/passkeys/login/options').get_json()
    assertion = auth.get(opts['challenge'])
    assert fresh.post('/passkeys/login/verify', json={'credential': assertion}).status_code == 200
    assert app.test_client().post('/passkeys/login/verify', json={'credential': assertion}).status_code == 401
    # même client : le challenge a été consommé, même avec une nouvelle assertion (compteur plus élevé)
    assert fresh.post('/passkeys/login/verify', json={'credential': assertion}).status_code == 401
    again = auth.get(opts['challenge'])
    assert fresh.post('/passkeys/login/verify', json={'credential': again}).status_code == 401


def test_assertion_signed_by_another_key_is_rejected(app, client, user):
    auth = SoftAuthenticator()
    _password_login(client)
    _register(client, auth)
    fresh = app.test_client()
    opts = fresh.post('/passkeys/login/options').get_json()
    forged = auth.get(opts['challenge'], key=ec.generate_private_key(ec.SECP256R1()))
    assert fresh.post('/passkeys/login/verify', json={'credential': forged}).status_code == 401
    assert fresh.get('/auth/profile').status_code == 302


def test_unknown_credential_and_missing_challenge_are_rejected(app, client, user):
    stranger = SoftAuthenticator()
    fresh = app.test_client()
    opts = fresh.post('/passkeys/login/options').get_json()
    assert fresh.post('/passkeys/login/verify',
                      json={'credential': stranger.get(opts['challenge'])}).status_code == 401
    assert app.test_client().post('/passkeys/login/verify', json={}).status_code == 401


def test_user_handle_must_match_the_credential_owner(app, client, user):
    auth = SoftAuthenticator(user_handle=b'999')
    _password_login(client)
    _register(client, auth)
    assert _login_with(app.test_client(), auth).status_code == 401


def test_inactive_account_cannot_sign_in_with_passkey(app, client, user):
    auth = SoftAuthenticator()
    _password_login(client)
    _register(client, auth)
    user.is_active = False
    db.session.commit()
    fresh = app.test_client()
    assert _login_with(fresh, auth).status_code == 403
    assert fresh.get('/auth/profile').status_code == 302


def test_registration_requires_login(client):
    assert client.post('/passkeys/register/options').status_code == 302
    assert client.post('/passkeys/register/verify', json={}).status_code == 302


def test_same_authenticator_cannot_be_registered_twice(app, client, user):
    auth = SoftAuthenticator()
    _password_login(client)
    assert _register(client, auth).status_code == 200
    assert _register(client, auth).status_code in (400, 409)
    assert Passkey.query.count() == 1


def test_delete_only_own_passkey(app, client, user):
    auth = SoftAuthenticator()
    _password_login(client)
    _register(client, auth)
    pk = Passkey.query.one()

    _make_user('bob@example.com')
    other = app.test_client()
    _password_login(other, 'bob@example.com')
    other.post(f'/passkeys/{pk.id}/delete')
    assert Passkey.query.count() == 1

    client.post(f'/passkeys/{pk.id}/delete')
    assert Passkey.query.count() == 0


def test_pages_render_with_passkey_ui(app, client, user):
    assert b'data-passkey-action="login"' in client.get('/auth/login').data
    _password_login(client)
    html = client.get('/auth/profile').data
    assert b'data-passkey-action="register"' in html and b'js/passkeys.js' in html
