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


# ─── Republications TED / TED ─────────────────────────────────────────────────

from app.models import UserHiddenDossier, UserSeenDossier  # noqa: E402
from app.services.scheduler import deduplicate_ted_republications  # noqa: E402


def _ted(idweb, parution, **kw):
    kw.setdefault('limite', date(2026, 12, 4))
    kw.setdefault('acheteur', 'IMPRIMERIE NATIONALE SA')
    kw.setdefault('objet', 'Fourniture, maintenance et support d\'une solution de sauvegarde')
    return _dossier(idweb, source='TED', dateparution=parution, nature='APPEL_OFFRE', **kw)


def test_ted_republication_keeps_latest_and_hides_older(app):
    old = _ted('TED-765550-2026', date(2026, 11, 4))
    new = _ted('TED-772769-2026', date(2026, 11, 6))
    assert deduplicate_ted_republications(app) == 1
    db.session.refresh(old); db.session.refresh(new)
    assert old.is_duplicate is True
    assert not new.is_duplicate
    assert deduplicate_ted_republications(app) == 0   # idempotent


def test_ted_republication_order_does_not_depend_on_insertion(app):
    new = _ted('TED-2', date(2026, 11, 6))
    old = _ted('TED-1', date(2026, 11, 4))
    deduplicate_ted_republications(app)
    db.session.refresh(old); db.session.refresh(new)
    assert old.is_duplicate is True and not new.is_duplicate


def test_third_republication_hides_the_previous_ones(app):
    a = _ted('TED-1', date(2026, 11, 4))
    b = _ted('TED-2', date(2026, 11, 6))
    deduplicate_ted_republications(app)
    c = _ted('TED-3', date(2026, 11, 9))
    deduplicate_ted_republications(app)
    for d in (a, b, c):
        db.session.refresh(d)
    assert (a.is_duplicate, b.is_duplicate, bool(c.is_duplicate)) == (True, True, False)


@pytest.mark.parametrize('other', [
    {'limite': date(2026, 12, 20)},            # autre date limite
    {'acheteur': 'Autre acheteur'},            # autre acheteur
    {'objet': 'Fourniture de mobilier'},       # autre objet
    {'country': 'BE'},                         # autre pays
    {'limite': None},                          # pas de date limite : trop risqué
])
def test_ted_different_notices_are_not_merged(app, other):
    a = _ted('TED-1', date(2026, 11, 4))
    b = _ted('TED-2', date(2026, 11, 6), **other)
    assert deduplicate_ted_republications(app) == 0
    db.session.refresh(a); db.session.refresh(b)
    assert not a.is_duplicate and not b.is_duplicate


def test_ted_award_notices_are_never_merged(app):
    a = _ted('TED-1', date(2026, 11, 4))
    b = _ted('TED-2', date(2026, 11, 6))
    b.nature = 'ATTRIBUTION'
    db.session.commit()
    assert deduplicate_ted_republications(app) == 0


def test_republication_moves_watchlist_and_avoids_second_alert(app):
    from app.services.mailer import _get_new_dossiers_for_user
    old = _ted('TED-1', date(2026, 11, 4))
    new = _ted('TED-2', date(2026, 11, 6))
    u = _user()
    other = _user(email='o@example.com')
    db.session.add_all([
        WatchlistItem(user_id=u.id, idweb='TED-1', note='important'),
        WatchlistItem(user_id=other.id, idweb='TED-1'),
        WatchlistItem(user_id=other.id, idweb='TED-2'),      # suit déjà l'avis conservé
        UserNotifiedDossier(user_id=u.id, idweb='TED-1'),
        UserHiddenDossier(user_id=other.id, idweb='TED-1'),
        UserSeenDossier(user_id=u.id, idweb='TED-1'),
    ])
    db.session.commit()

    deduplicate_ted_republications(app)

    mine = WatchlistItem.query.filter_by(user_id=u.id).all()
    assert [(w.idweb, w.note) for w in mine] == [('TED-2', 'important')]
    theirs = WatchlistItem.query.filter_by(user_id=other.id).all()
    assert [w.idweb for w in theirs] == ['TED-2']              # pas de doublon d'unicité
    assert UserHiddenDossier.query.filter_by(user_id=other.id, idweb='TED-2').count() == 1
    assert UserSeenDossier.query.filter_by(user_id=u.id, idweb='TED-2').count() == 1
    # u avait déjà été alerté pour la première publication : pas de seconde alerte
    assert 'TED-2' not in {d.idweb for d in _get_new_dossiers_for_user(u)}


def test_boamp_ted_dedup_runs_republication_pass_first(app):
    boamp = _dossier('26-1', objet='Sauvegarde', acheteur='Ville de Lyon', limite=date(2026, 5, 1))
    old = _ted('TED-1', date(2026, 11, 4), objet='Sauvegarde', acheteur='Ville de Lyon',
               limite=date(2026, 5, 1), urlgravure='https://ted/old')
    new = _ted('TED-2', date(2026, 11, 6), objet='Sauvegarde', acheteur='Ville de Lyon',
               limite=date(2026, 5, 1), urlgravure='https://ted/new')
    deduplicate_boamp_ted(app)
    for d in (boamp, old, new):
        db.session.refresh(d)
    assert old.is_duplicate and new.is_duplicate   # tous deux doublons du BOAMP
    assert boamp.alt_source_url in ('https://ted/old', 'https://ted/new')
