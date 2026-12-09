from app.services.ted_api import (
    _cpv_base, _fmt_date, _is_attribution_notice, _multilang, _normalize_ted_record,
)


def test_multilang_variants():
    assert _multilang(None) == ''
    assert _multilang('texte') == 'texte'
    assert _multilang(['a', 'b']) == 'a'
    assert _multilang({'eng': 'hello', 'fra': ['bonjour']}, 'fra', 'eng') == 'bonjour'
    assert _multilang({'deu': 'hallo'}, 'fra', 'eng') == 'hallo'  # repli sur n'importe quelle langue
    assert _multilang({}, 'fra') == ''


def test_fmt_date_strips_timezone_and_handles_lists():
    assert _fmt_date('2025-04-14+02:00') == '2025-04-14'
    assert _fmt_date(['2025-04-14+02:00']) == '2025-04-14'
    assert _fmt_date(None) == '' and _fmt_date([]) == ''


def test_cpv_base_drops_check_digit():
    assert _cpv_base('48710000-2') == '48710000'
    assert _cpv_base('48710000') == '48710000'


def test_attribution_detection():
    assert _is_attribution_notice({'TD': '3'})
    assert _is_attribution_notice({'notice-type': 'can-standard'})
    assert not _is_attribution_notice({'notice-type': 'can-modif'})  # modification, pas attribution
    assert not _is_attribution_notice({'notice-type': 'cn-standard'})
    assert not _is_attribution_notice({})


def _notice(**kw):
    base = {
        'ND': '123456-2026',
        'CY': ['FRA'],
        'BT-21-Procedure': {'fra': 'Sauvegarde des données', 'eng': 'Data backup'},
        'AU': {'fra': ['Ville de Lyon']},
        'PC': ['48710000-2', '48710000-2', '72000000-5'],
        'RC': ['FR101', '00'],
        'PD': '2026-03-02+01:00',
        'DT': '2026-04-15+02:00',
        'NC': 'services',
        'buyer-email': ['achats@lyon.fr'],
        'DD': 36,
        'links': {'html': {'FRA': 'https://ted.europa.eu/fr/notice/123456-2026/html'}},
    }
    base.update(kw)
    return base


def test_normalize_ted_record_full():
    r = _normalize_ted_record(_notice())
    assert r['idweb'] == 'TED-123456-2026'
    assert r['country'] == 'FR'
    assert r['objet_marche'] == 'Sauvegarde des données'
    assert r['acheteur_nom'] == 'Ville de Lyon'
    assert r['descripteur_libelle'] == '48710000, 72000000'  # dédoublonné, sans chiffre de contrôle
    assert r['code_departement'] == '10'
    assert r['dateparution'] == '2026-03-02'
    assert r['datelimitereponse'] == '2026-04-15'
    assert r['contact_email'] == 'achats@lyon.fr'
    assert (r['duration_value'], r['duration_unit']) == ('36', 'MONTH')
    assert r['urlgravure'].endswith('/html')
    assert r['nature'] == 'APPEL_OFFRE' and r['_ted_is_attribution'] is False


def test_normalize_ted_record_attribution_and_foreign_country():
    r = _normalize_ted_record(_notice(CY=['ESP'], RC=['ES300'], **{'notice-type': 'can-standard'}))
    assert r['country'] == 'ES'
    assert r['nature'] == 'ATTRIBUTION' and r['_ted_is_attribution'] is True
    assert r['code_departement'] == ''  # le département n'est déduit que pour la France


def test_normalize_ted_record_title_fallback_and_url_fallback():
    n = _notice(TI={'fra': 'France – Services – Sauvegarde cloud'}, links=None)
    del n['BT-21-Procedure']
    r = _normalize_ted_record(n)
    assert r['objet_marche'] == 'Sauvegarde cloud'
    assert r['urlgravure'] == 'https://ted.europa.eu/fr/notice/-/detail/123456-2026'


def test_normalize_ted_record_minimal_notice_does_not_crash():
    r = _normalize_ted_record({'ND': '1-2026'})
    assert r['idweb'] == 'TED-1-2026'
    assert r['country'] == 'FR'
    assert r['duration_value'] is None and r['datelimitereponse'] == ''


def test_normalize_ted_record_invalid_duration():
    assert _normalize_ted_record(_notice(DD='abc'))['duration_value'] is None
    assert _normalize_ted_record(_notice(DD=[12]))['duration_value'] == '12'
