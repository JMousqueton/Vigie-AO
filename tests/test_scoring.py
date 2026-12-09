from app.services.scoring import calculate_score, explain_score, score_stars


def test_score_stars_thresholds():
    assert [score_stars(s) for s in (0, 1, 19, 20, 39, 40, 59, 60, 79, 80, 100)] == \
        [0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5]


def test_no_match_scores_zero():
    score, matched = calculate_score(objet_marche="Fourniture de mobilier de bureau")
    assert score == 0 and matched == []


def test_haute_keyword_weighs_20():
    score, matched = calculate_score(objet_marche="Solution de sauvegarde des données")
    assert score == 20 and matched == ['sauvegarde']


def test_score_is_capped_at_100():
    text = "sauvegarde backup ransomware PRA PCA stockage NAS cloud cybersécurité"
    score, _ = calculate_score(objet_marche=text)
    assert score == 100


def test_matching_is_case_insensitive():
    score, _ = calculate_score(objet_marche="BACKUP externalisé")
    assert score == 20


def test_explain_score_reports_field_and_excerpt():
    res = explain_score(objet_marche="Marché de sauvegarde et archivage")
    kws = {r['keyword']: r for r in res}
    assert kws['sauvegarde']['weight'] == 20
    assert kws['sauvegarde']['field_key'] == 'objet_marche'
    assert 'sauvegarde' in kws['sauvegarde']['excerpt']
    assert kws['archivage']['category'] == 'contexte'
