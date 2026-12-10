import os

import pytest

# Empêche le démarrage du scheduler pendant les tests
os.environ['WERKZEUG_RUN_MAIN'] = 'false'


@pytest.fixture()
def app():
    from app import create_app, db

    app = create_app('testing')

    @app.teardown_request
    def _forget_login(exc):
        # La fixture garde un seul app context ouvert : sans ça, Flask-Login met en cache
        # l'utilisateur dans g et le fait « fuiter » d'un client de test à l'autre.
        from flask import g
        g.pop('_login_user', None)

    with app.app_context():
        db.create_all()
        yield app
        db.session.remove()
        db.drop_all()


@pytest.fixture()
def client(app):
    return app.test_client()
