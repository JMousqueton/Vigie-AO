import json

from app.services.boamp_api import (
    _extract_reference, aggregate_into_dossiers, extract_contact_email,
    normalize_record,
)


def _rec(idweb, etat='INITIAL', nature='APPEL_OFFRE', date='2026-01-10', **kw):
    return {'idweb': idweb, 'etat': etat, 'nature': nature, 'dateparution': date, **kw}


# ─── _extract_reference ───────────────────────────────────────────────────────

def test_reference_initial_is_own_idweb():
    assert _extract_reference(_rec('26-1')) == '26-1'


def test_reference_from_gestion_dict_and_json_string():
    gestion = {'REFERENCE': {'IDWEB': '26-1'}}
    assert _extract_reference(_rec('26-2', gestion=gestion)) == '26-1'
    assert _extract_reference(_rec('26-2', gestion=json.dumps(gestion))) == '26-1'


def test_reference_ignores_self_reference():
    assert _extract_reference(_rec('26-1', gestion={'REFERENCE': {'IDWEB': '26-1'}})) == '26-1'


def test_reference_rectificatif_uses_anterior_notice():
    donnees = {'RECTIF': {'ANNONCE_ANTERIEUR': {'REFERENCE': {'IDWEB': '26-1'}}}}
    assert _extract_reference(_rec('26-5', etat='RECTIFICATIF', donnees=donnees)) == '26-1'


def test_reference_attribution_finds_nested_idweb():
    donnees = {'a': [{'b': {'IDWEB': '26-1'}}]}
    assert _extract_reference(_rec('26-9', nature='ATTRIBUTION', donnees=donnees)) == '26-1'


def test_reference_survives_invalid_json():
    assert _extract_reference(_rec('26-9', etat='RECTIFICATIF', donnees='{not json')) == '26-9'


# ─── normalize_record ─────────────────────────────────────────────────────────

def test_normalize_record_maps_fields_and_flattens_lists():
    out = normalize_record(_rec(
        '26-1', objet='Sauvegarde', nomacheteur='Mairie', type_marche=['SERVICES'],
        code_departement=['75'], descripteur_libelle=['Logiciel', 'Stockage'],
        dateparution='2026-01-10T00:00:00+00:00', datelimitereponse='2026-02-01T12:00:00',
        url_avis='https://x/y',
    ))
    assert out['objet_marche'] == 'Sauvegarde'
    assert out['acheteur_nom'] == 'Mairie'
    assert out['type_marche'] == 'SERVICES'
    assert out['code_departement'] == '75'
    assert out['descripteur_libelle'] == 'Logiciel, Stockage'
    assert out['dateparution'] == '2026-01-10'
    assert out['datelimitereponse'] == '2026-02-01'
    assert out['urlgravure'] == 'https://x/y'


def test_normalize_record_tolerates_missing_fields():
    out = normalize_record({'idweb': '26-1'})
    assert out['idweb'] == '26-1'
    assert out['objet_marche'] == '' and out['dateparution'] == ''


# ─── aggregate_into_dossiers ──────────────────────────────────────────────────

def test_aggregate_groups_initial_rectifs_and_attribution():
    records = [
        _rec('26-1', date='2026-01-10'),
        _rec('26-1', etat='RECTIFICATIF', date='2026-01-20'),
        _rec('26-1', etat='RECTIFICATIF', date='2026-01-15'),
        _rec('26-1', nature='ATTRIBUTION', date='2026-03-01'),
    ]
    (d,) = aggregate_into_dossiers(records)
    assert d.idweb == '26-1'
    assert d.avis_initial['dateparution'] == '2026-01-10'
    assert [r['dateparution'] for r in d.rectificatifs] == ['2026-01-15', '2026-01-20']
    assert d.attribution['dateparution'] == '2026-03-01'
    assert d.date_derniere_activite == '2026-03-01'


def test_aggregate_orders_by_latest_activity_and_skips_empty_idweb():
    records = [_rec('A', date='2026-01-01'), _rec('B', date='2026-02-01'), _rec('', date='2026-05-01')]
    assert [d.idweb for d in aggregate_into_dossiers(records)] == ['B', 'A']


def test_aggregate_modification_does_not_override_attribution():
    records = [
        _rec('A', nature='ATTRIBUTION', date='2026-01-01'),
        _rec('A', etat='MODIFICATION', date='2026-02-01'),
    ]
    (d,) = aggregate_into_dossiers(records)
    assert d.attribution['etat'] == 'INITIAL'


def test_aggregate_annulation_overrides_attribution():
    records = [
        _rec('A', nature='ATTRIBUTION', date='2026-01-01'),
        _rec('A', etat='ANNULATION', date='2026-02-01'),
    ]
    (d,) = aggregate_into_dossiers(records)
    assert d.attribution['etat'] == 'ANNULATION'


# ─── extract_contact_email ────────────────────────────────────────────────────

def test_contact_email_from_eforms_path():
    donnees = {'EFORMS': {'ContractNotice': {'cac:ContractingParty': {
        'cac:Party': {'cac:Contact': {'cbc:ElectronicMail': 'achats@mairie.fr'}}}}}}
    assert extract_contact_email(donnees) == 'achats@mairie.fr'


def test_contact_email_regex_fallbacks():
    assert extract_contact_email({'x': 'écrire à a.b@c.org svp'}) == 'a.b@c.org'
    assert extract_contact_email('contact: z@y.io') == 'z@y.io'
    assert extract_contact_email(None) == ''
    assert extract_contact_email({'x': 'rien'}) == ''
