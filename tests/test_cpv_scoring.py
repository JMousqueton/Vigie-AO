"""Scoring TED / PLACE_ES : mots-clés dans le titre + codes CPV (avec plafond sans mot-clé)."""
import pytest

from app.services.place_es_api import compute_place_es_score, explain_place_es_score
from app.services.scoring import cap_cpv_points, score_stars
from app.services.ted_api import (
    _cpv_contributions, compute_ted_score, explain_ted_score,
)


def _rec(title, cpvs, country='FR'):
    return {'objet_marche': title, 'descripteur_libelle': ', '.join(cpvs), 'country': country}


# ─── Cas réels signalés ───────────────────────────────────────────────────────

def test_backup_notice_with_generic_cpv_gets_three_stars(app):
    """TED-789870-2026 : « solution de sauvegarde », CPV 48000000 + 72000000."""
    score, triggers = compute_ted_score(
        _rec("ACQUISITION D'UNE SOLUTION DE SAUVEGARDE", ['48000000', '72000000']))
    assert score == 50 and score_stars(score) == 3
    assert 'sauvegarde' in triggers
    assert any(t.startswith('CPV 48000000') for t in triggers)


def test_office_hardware_notice_is_not_boosted_by_printer_cpv(app):
    """TED-848128-2026 : matériel informatique/bureautique, aucun mot-clé."""
    cpvs = ['30200000', '30214000', '30232000', '30232100', '48821000', '48920000']
    score, triggers = compute_ted_score(
        _rec('Acquisition et livraison de matériels informatiques et bureautiques', cpvs))
    assert score_stars(score) == 1
    assert not any('30232' in t for t in triggers)       # imprimantes/périphériques : ignorés


# ─── Règles CPV ───────────────────────────────────────────────────────────────

def test_storage_prefix_matches_media_but_not_peripherals():
    assert [c['cpv'] for c in _cpv_contributions(['30233111'])] == ['30233111']
    assert _cpv_contributions(['30232000', '30232100']) == []


def test_prefix_counts_once_and_duplicates_are_ignored():
    contribs = _cpv_contributions(['48821000', '48821000', '48822000'])
    assert len(contribs) == 1 and contribs[0]['pts'] == 15


def test_backup_software_cpv_is_never_capped(app):
    score, _ = compute_ted_score(_rec('Acquisition de logiciels', ['48710000']))
    assert score == 20 and score_stars(score) == 2


def test_generic_it_cpv_alone_scores_nothing(app):
    """Paie, GED, administration électronique… : CPV IT génériques sans mot-clé → 0 étoile."""
    score, _ = compute_ted_score(_rec('Système de paie intégré', ['72000000', '48000000', '72212450']))
    assert score == 0 and score_stars(score) == 0


def test_generic_it_cpv_still_counts_with_a_title_keyword(app):
    with_kw, _ = compute_ted_score(_rec('Solution de sauvegarde', ['72000000']))
    without, _ = compute_ted_score(_rec('Solution de sauvegarde', []))
    assert with_kw == without + 10


def test_cpv_only_scoring_is_capped_below_two_stars(app):
    score, _ = compute_ted_score(_rec(
        'Fourniture de matériel', ['48821000', '30233000', '48820000', '72000000', '72300000']))
    assert 0 < score <= 19 and score_stars(score) == 1


def test_cap_does_not_apply_when_a_keyword_is_in_the_title(app):
    score, _ = compute_ted_score(_rec(
        'Stockage et sauvegarde', ['48821000', '30233000', '48820000', '72000000']))
    assert score > 40


def test_cap_helper_is_greedy_by_points_and_exempts_haute():
    contribs = [
        {'cpv': 'a', 'label': 'a', 'category': 'moyenne', 'pts': 15},
        {'cpv': 'b', 'label': 'b', 'category': 'moyenne', 'pts': 15},
        {'cpv': 'c', 'label': 'c', 'category': 'haute', 'pts': 20},
        {'cpv': 'd', 'label': 'd', 'category': 'contexte', 'pts': 10},
    ]
    capped = {c['cpv']: c['pts'] for c in cap_cpv_points(contribs, has_keyword=False)}
    assert capped == {'c': 20, 'a': 15, 'b': 4, 'd': 0}
    assert {c['cpv']: c['pts'] for c in cap_cpv_points(contribs, has_keyword=True)} == \
        {'a': 15, 'b': 15, 'c': 20, 'd': 10}


@pytest.mark.parametrize('title,cpvs', [
    ("ACQUISITION D'UNE SOLUTION DE SAUVEGARDE", ['48000000', '72000000']),
    ('Fourniture de matériel', ['48821000', '30233000', '48820000', '72000000']),
    ('Logiciels', ['48710000', '72000000']),
])
def test_explain_matches_compute(app, title, cpvs):
    rec = _rec(title, cpvs)
    score, _ = compute_ted_score(rec)
    explained = sum(t['weight'] for t in explain_ted_score(rec))
    assert min(explained, 100) == score


# ─── PLACE_ES : mêmes règles ──────────────────────────────────────────────────

def test_place_es_cpv_only_is_capped_but_backup_cpv_is_not(app):
    generic = {'objet_marche': 'Suministro de equipos', 'country': 'ES',
               '_cpv_codes': ['72000000', '72300000', '48800000']}
    score, _ = compute_place_es_score(generic)
    assert score_stars(score) == 1
    backup = {'objet_marche': 'Suministro de software', 'country': 'ES',
              '_cpv_codes': ['48710000', '72000000']}
    score, _ = compute_place_es_score(backup)
    assert score == 10  # 48710000 seul : 72000000 (contexte) ne rapporte rien sans mot-clé
    assert sum(t['weight'] for t in explain_place_es_score(
        {**backup, 'descripteur_libelle': '48710000, 72000000'})) == score


# ─── Recalcul global (admin : sauvegarde des mots-clés) ──────────────────────

def test_rescore_all_uses_each_sources_own_rules(app):
    import json
    from app import db
    from app.models import DossierCache
    from app.services.scoring import rescore_all_dossiers

    def add(idweb, source, title, cpv, country, score=0):
        db.session.add(DossierCache(idweb=idweb, source=source, country=country, nature='APPEL_OFFRE',
                                    objet_marche=title, descripteur_libelle=cpv, score_pertinence=score))
    add('TED-1', 'TED', 'Acquisition de logiciels', '48710000', 'FR', score=99)
    add('TED-2', 'TED', 'Matériel de bureau', '30232100, 48821000', 'FR', score=99)
    add('ES-1', 'PLACE_ES', 'Suministro', '48710000', 'ES', score=99)
    add('B-1', 'BOAMP', 'Solution de sauvegarde', '', 'FR', score=99)
    db.session.commit()

    rescore_all_dossiers()

    got = {d.idweb: d.score_pertinence for d in DossierCache.query.all()}
    assert got == {'TED-1': 20, 'TED-2': 15, 'ES-1': 10, 'B-1': 30}
    ted1 = DossierCache.query.filter_by(idweb='TED-1').one()
    assert any('48710000' in m for m in json.loads(ted1.mots_cles_matches))
