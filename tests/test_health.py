import pytest
import requests

from app import db, mail
from app.models import User
from app.services import health


@pytest.fixture()
def admin(app):
    u = User(prenom='A', nom='D', email='admin@example.com', password_hash='x',
             role='ADMIN', is_active=True)
    db.session.add(u)
    db.session.commit()
    return u


def _fail(source='TED', msg='HTTP 500'):
    health.start(source)
    health.note_error(source, msg)
    return health.finish(source, 0)


def test_success_resets_state(app):
    health.start('TED')
    st = health.finish('TED', 12)
    assert st['consecutive_failures'] == 0 and st['last_success']
    assert health.get_state('TED') == st  # persisté


def test_errors_with_zero_records_is_a_failure(app):
    st = _fail()
    assert st['consecutive_failures'] == 1
    assert st['last_error'] == 'HTTP 500' and st['last_failure']


def test_partial_errors_with_records_is_not_a_failure(app):
    health.start('BOAMP')
    health.note_error('BOAMP', 'timeout sur une requête')
    st = health.finish('BOAMP', 40)
    assert st['consecutive_failures'] == 0
    assert st['last_warning'] == 'timeout sur une requête'


def test_exception_is_a_failure_even_with_records(app):
    health.start('BOAMP')
    st = health.finish('BOAMP', 40, RuntimeError('boom'))
    assert st['consecutive_failures'] == 1 and st['last_error'] == 'boom'


def test_no_errors_and_no_records_is_not_a_failure(app):
    health.start('PLACE_ES')
    assert health.finish('PLACE_ES', 0)['consecutive_failures'] == 0


def test_alert_sent_once_at_threshold_then_recovery(app, admin):
    with mail.record_messages() as outbox:
        _fail(); _fail()
        assert outbox == []                      # sous le seuil (3)
        st = _fail()
        assert st['alerted'] is True and len(outbox) == 1
        assert outbox[0].recipients == ['admin@example.com']
        assert 'TED' in outbox[0].subject and 'panne' in outbox[0].subject
        _fail(); _fail()
        assert len(outbox) == 1                  # pas de spam pendant la panne
        health.start('TED')
        st = health.finish('TED', 5)
        assert st['alerted'] is False and st['consecutive_failures'] == 0
        assert len(outbox) == 2 and 'rétablie' in outbox[1].subject


def test_alert_retried_when_no_admin_to_notify(app):
    for _ in range(3):
        st = _fail()
    assert st['alerted'] is False                # personne à prévenir → on réessaiera
    db.session.add(User(prenom='A', nom='D', email='a@x.com', password_hash='x',
                        role='ADMIN', is_active=True))
    db.session.commit()
    with mail.record_messages() as outbox:
        st = _fail()
    assert st['alerted'] is True and len(outbox) == 1


def test_sources_are_tracked_independently(app):
    _fail('TED')
    health.start('BOAMP'); health.finish('BOAMP', 3)
    assert health.get_state('TED')['consecutive_failures'] == 1
    assert health.get_state('BOAMP')['consecutive_failures'] == 0


# ─── Intégration avec les vrais clients API (réseau simulé) ──────────────────

def test_ted_http_error_is_reported(app, monkeypatch):
    from app.services import ted_api

    class Resp:
        ok = False; status_code = 503; reason = 'Service Unavailable'
        text = 'down'
        def json(self): raise ValueError

    monkeypatch.setattr(ted_api.requests, 'post', lambda *a, **k: Resp())
    health.start('TED')
    assert ted_api._search_ted('q') == []
    st = health.finish('TED', 0)
    assert st['consecutive_failures'] == 1 and '503' in st['last_error']


def test_boamp_network_error_is_reported(app, monkeypatch):
    from app.services import boamp_api

    def boom(*a, **k):
        raise requests.ConnectionError('dns')
    monkeypatch.setattr(boamp_api.requests, 'get', boom)
    health.start('BOAMP')
    assert boamp_api._fetch_records({'limit': 10}) == []
    assert health.finish('BOAMP', 0)['consecutive_failures'] == 1


def test_place_es_html_response_is_reported(app, monkeypatch):
    from app.services import place_es_api

    class Resp:
        headers = {'Content-Type': 'text/html'}
        content = b'<html>'
        def raise_for_status(self): pass

    monkeypatch.setattr(place_es_api.requests, 'get', lambda *a, **k: Resp())
    health.start('PLACE_ES')
    assert place_es_api._fetch_url('https://x') == b''
    assert health.finish('PLACE_ES', 0)['consecutive_failures'] == 1


def test_refresh_job_records_failure_when_api_is_down(app, monkeypatch):
    """Bout en bout : le job BOAMP « réussit » sans données mais la panne est détectée."""
    from app.services import boamp_api, scheduler

    def boom(*a, **k):
        raise requests.ConnectionError('down')
    monkeypatch.setattr(boamp_api.requests, 'get', boom)
    scheduler.refresh_boamp_cache(app)
    assert health.get_state('BOAMP')['consecutive_failures'] == 1


def test_admin_sources_tab_shows_failures(app, client, admin):
    from app import bcrypt
    admin.password_hash = bcrypt.generate_password_hash('Passw0rdX').decode()
    db.session.commit()
    _fail('TED', 'HTTP 500')
    client.post('/auth/login', data={'email': 'admin@example.com', 'password': 'Passw0rdX'})
    html = client.get('/admin/').get_data(as_text=True)
    assert '1 échec(s) consécutif(s)' in html
