from datetime import date

import pytest

from app import db
from app.models import AlertLog, DossierCache, User, UserNotifiedDossier, WatchlistItem
from app.services.scheduler import _normalize, deduplicate_boamp_ted


def _dossier(idweb, source='BOAMP', country='FR', objet='Sauvegarde des données',
             acheteur='Ville de Lyon', limite=date(2026, 4, 15), score=40, **kw):
    d = DossierCache(idweb=idweb, source=source, country=country, objet_marche=objet,
                     acheteur_nom=acheteur, datelimitereponse=limite,
                     score_pertinence=score, **kw)
    db.session.add(d)
    db.session.commit()
    return d


def _user(country='FR', email='u@example.com'):
    u = User(prenom='U', nom='X', email=email, password_hash='x', role='USER',
             is_active=True, alert_enabled=True, country=country)
    db.session.add(u)
    db.session.commit()
    return u


# ─── Déduplication ────────────────────────────────────────────────────────────

def test_normalize():
    assert _normalize('  Ville   de LYON ') == 'ville de lyon'
    assert _normalize(None) == ''


def test_dedup_marks_ted_duplicate_and_links_urls(app):
    b = _dossier('26-1')
    t = _dossier('TED-1', source='TED', objet='  sauvegarde DES données ', acheteur='VILLE DE LYON',
                 urlgravure='https://ted/1')
    deduplicate_boamp_ted(app)
    db.session.refresh(b); db.session.refresh(t)
    assert t.is_duplicate is True
    assert b.is_duplicate in (False, None)
    assert b.alt_source_url == 'https://ted/1'


def test_dedup_accepts_substring_titles(app):
    _dossier('26-1', objet='Sauvegarde des données')
    t = _dossier('TED-1', source='TED', objet='Sauvegarde des données de la ville de Lyon')
    deduplicate_boamp_ted(app)
    db.session.refresh(t)
    assert t.is_duplicate is True


@pytest.mark.parametrize('ted_kwargs', [
    {'limite': date(2026, 5, 1)},          # date limite différente
    {'acheteur': 'Ville de Paris'},        # acheteur différent
    {'objet': 'Fourniture de mobilier'},   # objet différent
])
def test_dedup_does_not_mark_different_notices(app, ted_kwargs):
    _dossier('26-1')
    t = _dossier('TED-1', source='TED', **ted_kwargs)
    deduplicate_boamp_ted(app)
    db.session.refresh(t)
    assert not t.is_duplicate


def test_dedup_without_deadline_requires_exact_buyer(app):
    _dossier('26-1', limite=None)
    same = _dossier('TED-1', source='TED', limite=None)
    other = _dossier('TED-2', source='TED', limite=None, acheteur='Autre')
    deduplicate_boamp_ted(app)
    db.session.refresh(same); db.session.refresh(other)
    assert same.is_duplicate is True and not other.is_duplicate


# ─── Sélection des dossiers pour les alertes ──────────────────────────────────

def test_new_dossiers_filtered_by_country_and_score(app):
    from app.services.mailer import _get_new_dossiers_for_user
    _dossier('B1', source='BOAMP')
    _dossier('T-FR', source='TED', country='FR')
    _dossier('T-BE', source='TED', country='BE')
    _dossier('ES1', source='PLACE_ES', country='ES')
    _dossier('LOW', source='BOAMP', score=0)
    _dossier('DUP', source='TED', country='FR', is_duplicate=True)

    ids = lambda c: {d.idweb for d in _get_new_dossiers_for_user(_user(c, f'{c}@x.com'))}
    assert ids('FR') == {'B1', 'T-FR'}
    assert ids('BE') == {'T-BE'}
    assert ids('ES') == {'ES1'}
    assert ids('EU') == {'T-FR', 'T-BE', 'ES1'}


def test_new_dossiers_excludes_already_notified(app):
    from app.services.mailer import _get_new_dossiers_for_user
    _dossier('B1'); _dossier('B2')
    u = _user()
    db.session.add(UserNotifiedDossier(user_id=u.id, idweb='B1'))
    db.session.commit()
    assert [d.idweb for d in _get_new_dossiers_for_user(u)] == ['B2']


def test_watchlist_updates_only_for_new_rectificatifs(app):
    from app.services.mailer import _get_watchlist_updates
    d = _dossier('B1', rectificatifs_json='[{"a":1},{"a":2}]')
    u = _user()
    db.session.add(WatchlistItem(user_id=u.id, idweb='B1', nb_rectifs_at_add=2))
    db.session.commit()
    assert _get_watchlist_updates(u) == []
    u.watchlist_items[0].nb_rectifs_at_add = 1
    db.session.commit()
    assert [x['dossier'].idweb for x in _get_watchlist_updates(u)] == ['B1']


# ─── Envoi du digest ──────────────────────────────────────────────────────────

def test_digest_sends_once_then_is_empty(app):
    from app import mail
    from app.services.mailer import send_alert_digest
    _dossier('B1')
    u = _user()
    with mail.record_messages() as outbox:
        first = send_alert_digest(u, 'DAILY')
        second = send_alert_digest(u, 'DAILY')
    assert first == {'sent': True, 'new_dossiers': 1, 'watchlist': 0}
    assert second == 'empty'                      # déjà notifié : rien à renvoyer
    assert len(outbox) == 1 and outbox[0].recipients == ['u@example.com']
    assert 'nouveau' in outbox[0].subject         # utilisateur FR → gabarit français
    assert AlertLog.query.filter_by(user_id=u.id, was_sent=True).count() == 1


def test_digest_is_english_for_foreign_users(app):
    from app import mail
    from app.services.mailer import send_alert_digest
    _dossier('T-BE', source='TED', country='BE')
    with mail.record_messages() as outbox:
        send_alert_digest(_user('BE', 'be@x.com'), 'DAILY')
    assert 'new tender' in outbox[0].subject


def test_digest_skipped_when_alerts_disabled(app):
    from app.services.mailer import send_alert_digest
    _dossier('B1')
    u = _user()
    u.alert_enabled = False
    db.session.commit()
    assert send_alert_digest(u) is False
    assert send_alert_digest(u, force=True) is not False  # --user CLI ignore la préférence
