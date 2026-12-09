from app import db
from app.models import User


def _make_user(app, email='a@example.com', password='Passw0rdX', active=True):
    from app import bcrypt
    u = User(prenom='A', nom='B', email=email, role='USER', is_active=active,
             email_confirmed=active,
             password_hash=bcrypt.generate_password_hash(password).decode())
    db.session.add(u)
    db.session.commit()
    return u


def test_dashboard_requires_login(client):
    r = client.get('/')
    assert r.status_code == 302 and '/auth/login' in r.headers['Location']


def test_login_ok_and_bad_password(app, client):
    _make_user(app)
    bad = client.post('/auth/login', data={'email': 'a@example.com', 'password': 'nope'})
    assert bad.status_code == 200
    ok = client.post('/auth/login', data={'email': 'a@example.com', 'password': 'Passw0rdX'})
    assert ok.status_code == 302


def test_logout_rejects_get(app, client):
    _make_user(app)
    client.post('/auth/login', data={'email': 'a@example.com', 'password': 'Passw0rdX'})
    assert client.get('/auth/logout').status_code == 405
    assert client.post('/auth/logout').status_code == 302


def test_admin_area_forbidden_for_user(app, client):
    _make_user(app)
    client.post('/auth/login', data={'email': 'a@example.com', 'password': 'Passw0rdX'})
    r = client.get('/admin/')
    assert r.status_code in (302, 404)


def test_flash_messages_are_translated(app):
    from flask import g
    from flask_babel import gettext, force_locale
    msg = 'Email ou mot de passe incorrect.'
    with app.test_request_context():
        with force_locale('en'):
            assert gettext(msg) == 'Incorrect email or password.'
        with force_locale('fr'):
            assert gettext(msg) == msg
