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


def _login_admin(app, client):
    admin = _make_user(app, email='admin@example.com')
    admin.role = 'ADMIN'
    db.session.commit()
    client.post('/auth/login', data={'email': 'admin@example.com', 'password': 'Passw0rdX'})


def _reset_and_get_flashes(app, client, monkeypatch, mailer_result):
    import app.services.mailer as mailer
    monkeypatch.setattr(mailer, 'send_temp_password_email', lambda u, p: mailer_result)
    _login_admin(app, client)
    target = _make_user(app, email='target@example.com')
    old_hash = target.password_hash
    client.post(f'/admin/users/reset-password/{target.id}')
    with client.session_transaction() as sess:
        flashes = sess.get('_flashes', [])
    assert db.session.get(User, target.id).password_hash != old_hash
    return [cat for cat, _ in flashes]


def test_admin_reset_password_warns_when_email_fails(app, client, monkeypatch):
    assert _reset_and_get_flashes(app, client, monkeypatch, False) == ['warning']


def test_admin_reset_password_success_when_email_sent(app, client, monkeypatch):
    assert _reset_and_get_flashes(app, client, monkeypatch, True) == ['success']


def test_admin_import_keeps_only_invites_whose_email_was_sent(app, client, monkeypatch):
    import app.services.mailer as mailer
    monkeypatch.setattr(mailer, 'send_invitation_email',
                        lambda u, p: not u.email.startswith('fail'))
    _login_admin(app, client)
    client.post('/admin/import-emails', data={
        'email_list': 'ok1@example.com\nfail@example.com\nok2@example.com',
        'confirm': '1',
    })
    with client.session_transaction() as sess:
        flashes = sess.get('_flashes', [])
    emails = {u.email for u in User.query.all()}
    assert {'ok1@example.com', 'ok2@example.com'} <= emails
    assert 'fail@example.com' not in emails
    assert flashes[0] == ('success', '2 compte(s) créé(s), 0 ignoré(s) (déjà existant).')
    assert any(cat == 'warning' and 'fail@example.com' in msg for cat, msg in flashes)


def test_reset_user_password_service(app, monkeypatch):
    from app import bcrypt
    import app.services.mailer as mailer
    from app.services.accounts import reset_user_password

    user = _make_user(app, email='svc@example.com')

    pwd, sent = reset_user_password(user, notify=False)
    assert sent is None
    assert bcrypt.check_password_hash(user.password_hash, pwd)

    monkeypatch.setattr(mailer, 'send_temp_password_email', lambda u, p: False)
    pwd2, sent = reset_user_password(user)
    assert sent is False and pwd2 != pwd
    # Le mot de passe est enregistré même si l'email échoue.
    assert bcrypt.check_password_hash(db.session.get(User, user.id).password_hash, pwd2)

    def boom(u, p):
        raise RuntimeError('smtp down')
    monkeypatch.setattr(mailer, 'send_temp_password_email', boom)
    assert reset_user_password(user)[1] is False

    monkeypatch.setattr(mailer, 'send_temp_password_email', lambda u, p: True)
    assert reset_user_password(user)[1] is True
