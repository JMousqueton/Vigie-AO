"""flask tune-keywords : « protection des données » de haute à contexte, idempotent."""
from app.services import keywords as K


def _seed(app):
    K.save_country_keywords('FR', ['sauvegarde', 'protection des données', 'proxmox'],
                            ['sauvegarde', 'protection des données'], [], ['proxmox'], [])
    K.save_country_keywords('DE', ['Datensicherung', 'Datenschutz'],
                            ['Datensicherung', 'Datenschutz'], [], [], [])


def test_moves_data_protection_and_adds_fr_excludes(app):
    with app.app_context():
        _seed(app)
        changes = {c['country']: c for c in K.tune_data_protection_keywords()}
        assert changes['FR']['moved'] == ['protection des données']
        fr = K.get_country_keywords('FR')
        assert fr['haute'] == ['sauvegarde']
        assert 'protection des données' in fr['contexte'] and 'proxmox' in fr['contexte']
        assert 'sauvegarde de bâti' in fr['exclude']
        assert K.get_country_keywords('DE')['haute'] == ['Datensicherung']


def test_is_idempotent_and_dry_run_saves_nothing(app):
    with app.app_context():
        _seed(app)
        assert K.tune_data_protection_keywords(dry_run=True)
        assert K.get_country_keywords('FR')['haute'] == ['sauvegarde', 'protection des données']
        K.tune_data_protection_keywords()
        assert K.tune_data_protection_keywords() == []
