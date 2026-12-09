import os

import pytest

# Empêche le démarrage du scheduler pendant les tests
os.environ['WERKZEUG_RUN_MAIN'] = 'false'


@pytest.fixture()
def app():
    from app import create_app, db

    app = create_app('testing')
    with app.app_context():
        db.create_all()
        yield app
        db.session.remove()
        db.drop_all()


@pytest.fixture()
def client(app):
    return app.test_client()
