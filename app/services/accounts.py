"""
Opérations sur les comptes utilisateurs partagées entre le panel admin et la CLI.
"""
import secrets
import string

from flask import current_app

from app import db, bcrypt
from app.models import User


def generate_temp_password(length: int = 12) -> str:
    alphabet = string.ascii_letters + string.digits + '!@#$'
    while True:
        pwd = ''.join(secrets.choice(alphabet) for _ in range(length))
        if (any(c.isupper() for c in pwd)
                and any(c.islower() for c in pwd)
                and any(c.isdigit() for c in pwd)):
            return pwd


def reset_user_password(user: User, notify: bool = True) -> tuple[str, bool | None]:
    """Remplace le mot de passe par un mot de passe temporaire et l'envoie par email.

    Renvoie (mot_de_passe_temporaire, email_envoyé). email_envoyé vaut None
    quand notify=False. Le mot de passe est enregistré même si l'email échoue.
    L'email construit un lien absolu : il faut un contexte de requête.
    """
    temp_pwd = generate_temp_password()
    user.password_hash = bcrypt.generate_password_hash(temp_pwd).decode('utf-8')
    db.session.commit()
    if not notify:
        return temp_pwd, None
    # Le mailer journalise ses erreurs et renvoie False au lieu de lever.
    try:
        from app.services.mailer import send_temp_password_email
        sent = send_temp_password_email(user, temp_pwd)
    except Exception as exc:
        current_app.logger.error("Erreur envoi reset mdp : %s", exc)
        sent = False
    return temp_pwd, bool(sent)
