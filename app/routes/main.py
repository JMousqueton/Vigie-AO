"""
Routes principales : dashboard, détail dossier, refresh manuel, partage.
"""
import json
import secrets
from datetime import timedelta

from app.utils import utc_now

from flask import (
    Blueprint, render_template, redirect, url_for,
    flash, request, jsonify, current_app, session,
)
from flask_babel import gettext as _
from flask_login import login_required, current_user
from sqlalchemy import or_
from sqlalchemy.exc import IntegrityError

from app import db
from app.models import DossierCache, WatchlistItem, SharedLink, UserSeenDossier, UserHiddenDossier

main_bp = Blueprint('main', __name__)

PER_PAGE = 20


def _get_watchlist_ids(user_id: int) -> set[str]:
    items = WatchlistItem.query.filter_by(user_id=user_id).all()
    return {item.idweb for item in items}


def _count_hidden_for_country(hidden_ids: set, active_country: str) -> int:
    """Count hidden dossiers that belong to the active country view."""
    if not hidden_ids:
        return 0
    from app.models import DossierCache
    from app import db
    q = DossierCache.query.filter(
        DossierCache.idweb.in_(hidden_ids),
        DossierCache.is_duplicate == False,
    )
    if active_country == 'FR':
        q = q.filter(
            or_(
                DossierCache.source == 'BOAMP',
                db.and_(DossierCache.source == 'TED', DossierCache.country == 'FR'),
            )
        )
    elif active_country == 'EU':
        q = q.filter(DossierCache.source.in_(['TED', 'PLACE_ES']))
    else:
        q = q.filter(
            DossierCache.source != 'BOAMP',
            DossierCache.country == active_country,
        )
    return q.count()


@main_bp.route('/')
@login_required
def index():
    return redirect(url_for('main.dashboard'))


@main_bp.route('/dashboard')
@login_required
def dashboard():
    # Paramètres filtres
    filtre = request.args.get('filtre', 'tous')
    search = request.args.get('q', '').strip()
    dept = request.args.get('dept', '').strip()
    tri = request.args.get('tri', 'date_desc')
    page = request.args.get('page', 1, type=int)
    expire = request.args.get('expire', 'avec')    # 'avec' | 'sans'
    attribue = request.args.get('attribue', 'avec')  # 'avec' | 'sans'
    periode = request.args.get('periode', 'tous')    # 'tous' | 'actifs'
    sources = request.args.getlist('sources')        # ['BOAMP', 'TED'] — vide = toutes

    # Dossiers masqués par l'utilisateur (calculé avant le filtre)
    hidden_rows = UserHiddenDossier.query.filter_by(user_id=current_user.id).all()
    hidden_ids = {r.idweb for r in hidden_rows}

    query = DossierCache.query.filter(DossierCache.is_duplicate == False)

    # Filtre pays — superviseur/admin via session, tous les autres via leur profil
    supervisor_country = None
    if current_user.is_supervisor or current_user.is_admin:
        active_country = session.get('supervisor_country', current_user.country or 'FR')
        supervisor_country = active_country
    else:
        active_country = current_user.country or 'FR'

    if active_country == 'FR':
        query = query.filter(
            or_(
                DossierCache.source == 'BOAMP',
                db.and_(DossierCache.source == 'TED', DossierCache.country == 'FR'),
            )
        )
    elif active_country == 'EU':
        query = query.filter(DossierCache.source.in_(['TED', 'PLACE_ES']))
    else:
        # Inclure TED + toute source nationale (PLACE_ES, etc.) pour ce pays
        query = query.filter(
            DossierCache.source != 'BOAMP',
            DossierCache.country == active_country,
        )

    # Mots-clés d'exclusion : global ∪ spécifiques au pays actif
    from app.services.keywords import get_exclude_keywords
    exclude_kws = get_exclude_keywords(country=active_country)
    if exclude_kws and filtre not in ('watchlist', 'hidden'):
        for kw in exclude_kws:
            query = query.filter(
                DossierCache.objet_marche.notilike(f'%{kw}%'),
                or_(
                    DossierCache.descripteur_libelle.is_(None),
                    DossierCache.descripteur_libelle.notilike(f'%{kw}%'),
                ),
            )

    # Filtre type
    if filtre == 'hidden':
        # Afficher uniquement les dossiers masqués
        if hidden_ids:
            query = query.filter(DossierCache.idweb.in_(hidden_ids))
        else:
            query = query.filter(DossierCache.id == -1)  # rien
    elif filtre == 'avis':
        query = query.filter(
            DossierCache.has_rectificatif == False,
            DossierCache.has_attribution == False,
        ).filter(DossierCache.idweb.notin_(hidden_ids) if hidden_ids else True)
    elif filtre == 'rectificatifs':
        query = query.filter(DossierCache.has_rectificatif == True)
        if hidden_ids:
            query = query.filter(DossierCache.idweb.notin_(hidden_ids))
    elif filtre == 'attributions':
        query = query.filter(DossierCache.has_attribution == True)
        if hidden_ids:
            query = query.filter(DossierCache.idweb.notin_(hidden_ids))
    elif filtre == 'watchlist':
        wl_ids = _get_watchlist_ids(current_user.id)
        if wl_ids:
            query = query.filter(DossierCache.idweb.in_(wl_ids))
        else:
            query = query.filter(DossierCache.id == -1)  # résultat vide
        if hidden_ids:
            query = query.filter(DossierCache.idweb.notin_(hidden_ids))
    else:  # 'tous'
        if hidden_ids:
            query = query.filter(DossierCache.idweb.notin_(hidden_ids))

    # Score minimum : exclure les dossiers sans aucun déclencheur pertinent
    # (sauf watchlist/hidden où l'utilisateur a fait un choix explicite)
    if filtre not in ('watchlist', 'hidden'):
        query = query.filter(DossierCache.score_pertinence > 0)

    # Filtre département
    if dept:
        query = query.filter(DossierCache.code_departement == dept)

    # Filtre expirés
    if expire == 'sans':
        today = utc_now().date()
        query = query.filter(
            or_(
                DossierCache.datelimitereponse.is_(None),
                DossierCache.datelimitereponse >= today,
            )
        )

    # Filtre attribués
    if attribue == 'sans':
        query = query.filter(DossierCache.has_attribution == False)

    # Filtre période (actifs = parus dans les 90 derniers jours)
    if periode == 'actifs':
        cutoff = utc_now().date() - timedelta(days=90)
        query = query.filter(DossierCache.dateparution >= cutoff)

    # Filtre source
    valid_sources = {'BOAMP', 'TED', 'PLACE_ES'}
    sources = [s for s in sources if s in valid_sources]
    if sources:
        query = query.filter(DossierCache.source.in_(sources))

    # Recherche textuelle
    if search:
        like_pattern = f'%{search}%'
        query = query.filter(
            or_(
                DossierCache.objet_marche.ilike(like_pattern),
                DossierCache.acheteur_nom.ilike(like_pattern),
                DossierCache.descripteur_libelle.ilike(like_pattern),
                DossierCache.reference_boamp_initial.ilike(like_pattern),
                DossierCache.idweb.ilike(like_pattern),
            )
        )

    # Tri
    if tri == 'score_desc':
        query = query.order_by(DossierCache.score_pertinence.desc(), DossierCache.date_derniere_activite.desc())
    elif tri == 'date_asc':
        query = query.order_by(DossierCache.date_derniere_activite.asc())
    elif tri == 'deadline_asc':
        query = query.order_by(
            DossierCache.datelimitereponse.asc().nullslast(),
            DossierCache.date_derniere_activite.desc(),
        )
    else:  # date_desc (défaut)
        query = query.order_by(DossierCache.date_derniere_activite.desc())

    pagination = query.paginate(page=page, per_page=PER_PAGE, error_out=False)

    # Rediriger vers la dernière page valide si page hors-limites
    if page > pagination.pages > 0:
        return redirect(url_for('main.dashboard',
            page=pagination.pages, filtre=filtre, q=search, dept=dept,
            tri=tri, expire=expire, attribue=attribue, periode=periode,
            sources=sources,
        ))

    dossiers = pagination.items

    # Pre-compute today once and inject it into every dossier so that the
    # jours_restants / is_urgent / is_expired properties don't each call
    # utc_now() independently when the template iterates the list.
    today = utc_now().date()
    for d in dossiers:
        d._today = today

    # Watchlist IDs pour afficher les étoiles
    watchlist_ids = _get_watchlist_ids(current_user.id)

    # Dossiers déjà vus par l'utilisateur (pour le ruban NEW)
    page_idwebs = [d.idweb for d in dossiers]
    if page_idwebs:
        seen_rows = UserSeenDossier.query.filter(
            UserSeenDossier.user_id == current_user.id,
            UserSeenDossier.idweb.in_(page_idwebs),
        ).all()
        seen_ids = {r.idweb for r in seen_rows}
    else:
        seen_ids = set()

    # Stats filtrées par pays (même logique que le filtre principal)
    deadline_cutoff = today + timedelta(days=14)

    stats_base = DossierCache.query.filter(
        DossierCache.is_duplicate == False,
        DossierCache.score_pertinence > 0,
    )
    if active_country == 'FR':
        stats_base = stats_base.filter(
            or_(
                DossierCache.source == 'BOAMP',
                db.and_(DossierCache.source == 'TED', DossierCache.country == 'FR'),
            )
        )
    elif active_country == 'EU':
        stats_base = stats_base.filter(DossierCache.source.in_(['TED', 'PLACE_ES']))
    else:
        stats_base = stats_base.filter(
            DossierCache.source != 'BOAMP',
            DossierCache.country == active_country,
        )

    total = stats_base.count()
    nb_rectifs = stats_base.filter(DossierCache.has_rectificatif == True).count()
    nb_attributions = stats_base.filter(DossierCache.has_attribution == True).count()
    nb_urgents = stats_base.filter(
        DossierCache.datelimitereponse >= today,
        DossierCache.datelimitereponse <= deadline_cutoff,
        DossierCache.has_attribution == False,
    ).count()

    # Dernière mise à jour cache + indicateur de fraîcheur
    last_fetched = db.session.query(db.func.max(DossierCache.fetched_at)).scalar()
    if last_fetched:
        age_hours = (utc_now() - last_fetched).total_seconds() / 3600
        if age_hours < 4:
            freshness = 'fresh'    # vert
        elif age_hours < 24:
            freshness = 'stale'    # orange
        else:
            freshness = 'old'      # rouge
    else:
        freshness = 'old'

    # Départements disponibles pour le filtre
    depts = db.session.query(DossierCache.code_departement).filter(
        DossierCache.code_departement.isnot(None)
    ).distinct().order_by(DossierCache.code_departement).all()
    dept_list = [d[0] for d in depts if d[0]]

    return render_template(
        'main/dashboard.html',
        dossiers=dossiers,
        pagination=pagination,
        watchlist_ids=watchlist_ids,
        seen_ids=seen_ids,
        hidden_ids=hidden_ids,
        nb_hidden=_count_hidden_for_country(hidden_ids, active_country),
        filtre=filtre,
        search=search,
        dept=dept,
        tri=tri,
        expire=expire,
        attribue=attribue,
        periode=periode,
        sources=sources,
        all_sources=(
            ['BOAMP', 'TED'] if active_country == 'FR'
            else ['TED', 'PLACE_ES'] if active_country == 'ES'
            else ['TED']
        ),
        total=total,
        nb_rectifs=nb_rectifs,
        nb_attributions=nb_attributions,
        nb_urgents=nb_urgents,
        last_fetched=last_fetched,
        freshness=freshness,
        dept_list=dept_list,
        today=today,
        supervisor_country=supervisor_country,
        active_country=active_country,
    )


@main_bp.route('/set-supervisor-country')
@login_required
def set_supervisor_country():
    """Permet à un superviseur de changer le pays affiché dans le dashboard."""
    if not current_user.is_supervisor and not current_user.is_admin:
        return redirect(url_for('main.dashboard'))
    from app.routes.auth import COUNTRY_CHOICES
    valid = {c[0] for c in COUNTRY_CHOICES}
    country = request.args.get('country', 'FR')
    if country in valid:
        session['supervisor_country'] = country
    return redirect(url_for('main.dashboard'))


@main_bp.route('/mark-seen', methods=['POST'])
@login_required
def mark_seen():
    """Marque une liste d'idwebs comme vus pour l'utilisateur courant."""
    data = request.get_json(silent=True) or {}
    idwebs = data.get('idwebs', [])
    if not isinstance(idwebs, list):
        return jsonify({'ok': False}), 400

    idwebs = idwebs[:50]  # sécurité : max 50 par appel
    now = utc_now()

    # Récupérer en une seule requête ceux déjà vus
    already_seen = {
        r.idweb for r in UserSeenDossier.query.filter(
            UserSeenDossier.user_id == current_user.id,
            UserSeenDossier.idweb.in_(idwebs),
        ).all()
    }

    for idweb in idwebs:
        if idweb not in already_seen:
            db.session.add(UserSeenDossier(user_id=current_user.id, idweb=idweb, seen_at=now))

    try:
        db.session.commit()
    except IntegrityError:
        # Race condition multi-onglets : on ignore, les lignes existent déjà
        db.session.rollback()
    return jsonify({'ok': True, 'marked': len(idwebs)})


@main_bp.route('/hide-toggle/<idweb>', methods=['POST'])
@login_required
def hide_toggle(idweb):
    """Masque ou démasque un dossier pour l'utilisateur courant."""
    existing = UserHiddenDossier.query.filter_by(user_id=current_user.id, idweb=idweb).first()
    if existing:
        db.session.delete(existing)
        db.session.commit()
        return jsonify({'status': 'shown', 'idweb': idweb})
    else:
        db.session.add(UserHiddenDossier(user_id=current_user.id, idweb=idweb))
        try:
            db.session.commit()
        except IntegrityError:
            db.session.rollback()
        return jsonify({'status': 'hidden', 'idweb': idweb})


@main_bp.route('/dossier/<idweb>')
@login_required
def detail(idweb):
    dossier = DossierCache.query.filter_by(idweb=idweb).first_or_404()

    # Calcul des diffs entre avis initial et rectificatifs
    from app.services.boamp_api import diff_rectificatif
    rectifs = dossier.rectificatifs
    diffs = []

    initial_data = {
        'objet_marche': dossier.objet_marche,
        'datelimitereponse': str(dossier.datelimitereponse) if dossier.datelimitereponse else None,
        'lieu_execution': dossier.lieu_execution,
        'acheteur_nom': dossier.acheteur_nom,
        'reference_boamp': dossier.reference_boamp_initial,
        'dateparution': str(dossier.dateparution) if dossier.dateparution else None,
    }
    precedents = [initial_data] + rectifs[:-1] if rectifs else [initial_data]

    for i, rectif in enumerate(rectifs):
        precedent = precedents[i] if i < len(precedents) else initial_data
        diff = diff_rectificatif(precedent, rectif)
        diffs.append({'rectificatif': rectif, 'diff': diff, 'index': i + 1})

    # Watchlist item
    wl_item = WatchlistItem.query.filter_by(
        user_id=current_user.id, idweb=idweb
    ).first()

    # Pense-bête
    from app.models import Reminder
    reminder_item = Reminder.query.filter_by(
        user_id=current_user.id, idweb=idweb
    ).first()

    # Données attribution enrichies
    attribution = dossier.attribution
    from app.services.boamp_api import extract_lots_titulaires, extract_contract_period
    lots_titulaires = extract_lots_titulaires(attribution) if attribution else []
    contract_periods = extract_contract_period(attribution) if attribution else []

    # Marché classé sans suite : titulaire == acheteur émetteur
    acheteur_norm = (dossier.acheteur_nom or '').lower().strip()
    winner_names = [lt['titulaire'] for lt in lots_titulaires if lt.get('titulaire')]
    if not winner_names and attribution:
        w = attribution.get('acheteur_nom', '')
        if w:
            winner_names = [w]
    is_sans_suite = bool(winner_names) and all(
        w.lower().strip() == acheteur_norm for w in winner_names
    )

    # Explication détaillée des déclencheurs (calculée à l'affichage, pas stockée)
    if dossier.source == 'TED':
        from app.services.ted_api import explain_ted_score
        trigger_details = explain_ted_score({
            'objet_marche':        dossier.objet_marche or '',
            'descripteur_libelle': dossier.descripteur_libelle or '',
            'country':             dossier.country or '',
        })
    elif dossier.source == 'PLACE_ES':
        from app.services.place_es_api import explain_place_es_score
        trigger_details = explain_place_es_score({
            'objet_marche':        dossier.objet_marche or '',
            'descripteur_libelle': dossier.descripteur_libelle or '',
        })
    else:
        from app.services.scoring import explain_score
        trigger_details = explain_score(
            objet_marche=dossier.objet_marche or '',
            descripteur_libelle=dossier.descripteur_libelle or '',
            famille_denomination=dossier.famille_denomination or '',
        )

    # Date de fin de marché suggérée = datelimitereponse + durée (pour les APPEL_OFFRE)
    suggested_reminder_date = None
    if dossier.datelimitereponse and dossier.nature != 'ATTRIBUTION':
        duration_value = dossier.duree_marche_valeur
        duration_unit  = dossier.duree_marche_unite

        # Colonnes ajoutées récemment : essayer de résoudre à la volée
        if not duration_value:
            if dossier.source == 'BOAMP':
                from app.services.boamp_api import fetch_dossier_duration, extract_initial_duration
                # 1. Chercher dans les donnees des rectificatifs (déjà en base)
                for rectif in dossier.rectificatifs:
                    duration_value, duration_unit = extract_initial_duration(rectif.get('donnees'))
                    if duration_value:
                        break
                # 2. Appel API ciblé en dernier recours
                if not duration_value:
                    duration_value, duration_unit = fetch_dossier_duration(dossier.idweb)
            elif dossier.source == 'TED':
                from app.services.ted_api import fetch_ted_duration
                duration_value, duration_unit = fetch_ted_duration(dossier.idweb)
            # 3. Mettre en cache pour éviter ce lookup au prochain affichage
            if duration_value:
                dossier.duree_marche_valeur = duration_value
                dossier.duree_marche_unite  = duration_unit
                from app import db as _db
                _db.session.commit()

        if duration_value and duration_unit:
            try:
                import calendar
                from datetime import date as _date, timedelta as _td
                n    = int(duration_value)
                base = dossier.datelimitereponse
                if duration_unit == 'DAY':
                    suggested_reminder_date = base + _td(days=n)
                elif duration_unit == 'MONTH':
                    m = base.month - 1 + n
                    y = base.year + m // 12
                    m = m % 12 + 1
                    d = min(base.day, calendar.monthrange(y, m)[1])
                    suggested_reminder_date = _date(y, m, d)
                elif duration_unit == 'YEAR':
                    suggested_reminder_date = base.replace(year=base.year + n)
            except Exception:
                pass

    return render_template(
        'main/detail.html',
        dossier=dossier,
        diffs=diffs,
        wl_item=wl_item,
        attribution=attribution,
        lots_titulaires=lots_titulaires,
        contract_periods=contract_periods,
        is_sans_suite=is_sans_suite,
        reminder_item=reminder_item,
        trigger_details=trigger_details,
        suggested_reminder_date=suggested_reminder_date,
        today=utc_now().date(),
    )


@main_bp.route('/refresh', methods=['POST'])
@login_required
def manual_refresh():
    if not current_user.is_admin:
        flash(_('Accès refusé.'), 'danger')
        return redirect(url_for('main.dashboard'))

    try:
        from app.services.scheduler import refresh_boamp_cache
        refresh_boamp_cache(current_app._get_current_object())
        flash(_('Données BOAMP rafraîchies avec succès.'), 'success')
        current_app.logger.info("Refresh manuel déclenché par %s", current_user.email)
    except Exception as exc:
        flash(_('Erreur lors du refresh : %(err)s', err=exc), 'danger')
        current_app.logger.error("Erreur refresh manuel : %s", exc)

    return redirect(url_for('main.dashboard'))


@main_bp.route('/set-theme', methods=['POST'])
@login_required
def set_theme():
    """Bascule entre dark et light, persiste en session + colonne User."""
    data = request.get_json(silent=True) or {}
    theme = data.get('theme', 'dark')
    if theme not in ('dark', 'light'):
        return jsonify({'error': 'invalid theme'}), 400

    session['theme'] = theme
    session.permanent = True

    current_user.theme = theme
    db.session.commit()

    return jsonify({'theme': theme})


@main_bp.route('/api/keywords')
@login_required
def api_keywords():
    """Retourne les mots-clés globaux et pays en lecture seule."""
    from app.services.keywords import get_search_keywords, get_scoring_keywords
    country = request.args.get('country') or None

    def _build(c):
        scoring = get_scoring_keywords(country=c)
        search  = get_search_keywords(country=c)
        # Mots-clés présents dans scoring (toutes catégories)
        scored_set = set(
            kw.lower()
            for cat in ('haute', 'moyenne', 'contexte')
            for kw in scoring.get(cat, [])
        )
        # search-only = dans search mais absent du scoring
        search_only = [kw for kw in search if kw.lower() not in scored_set]
        return {
            'haute':       scoring.get('haute', []),
            'moyenne':     scoring.get('moyenne', []),
            'contexte':    scoring.get('contexte', []),
            'search_only': search_only,
        }

    global_data  = _build(None)
    country_data = _build(country) if country else None

    # Mots-clés locaux = ceux qui n'existent pas dans global
    if country_data:
        global_all = set(
            kw.lower()
            for cat in ('haute', 'moyenne', 'contexte', 'search_only')
            for kw in global_data.get(cat, [])
        )
        local_data = {
            cat: [kw for kw in kws if kw.lower() not in global_all]
            for cat, kws in country_data.items()
        }
    else:
        local_data = None

    return jsonify({'global': global_data, 'local': local_data, 'country': country})


@main_bp.route('/api/stats')
@login_required
def api_stats():
    """Endpoint JSON pour les stats du dashboard."""
    total = DossierCache.query.count()
    nb_rectifs = DossierCache.query.filter(DossierCache.has_rectificatif == True).count()
    nb_attributions = DossierCache.query.filter(DossierCache.has_attribution == True).count()
    last_fetched = db.session.query(db.func.max(DossierCache.fetched_at)).scalar()

    return jsonify({
        'total': total,
        'nb_rectifs': nb_rectifs,
        'nb_attributions': nb_attributions,
        'last_fetched': last_fetched.isoformat() if last_fetched else None,
    })


# ─── Partage de dossier ───────────────────────────────────────────────────────

@main_bp.route('/dossier/<idweb>/share', methods=['POST'])
@login_required
def share_dossier(idweb):
    """Génère (ou retourne l'existant) un lien de partage pour ce dossier."""
    dossier = DossierCache.query.filter_by(idweb=idweb).first_or_404()

    # Réutiliser un lien existant non expiré créé par cet utilisateur
    existing = SharedLink.query.filter_by(
        idweb=idweb, created_by=current_user.id
    ).filter(
        (SharedLink.expires_at == None) | (SharedLink.expires_at > utc_now())
    ).first()

    if existing:
        token = existing.token
    else:
        token = secrets.token_urlsafe(32)   # 43 chars URL-safe, non-devinable
        link = SharedLink(
            token=token,
            idweb=idweb,
            created_by=current_user.id,
            expires_at=utc_now() + timedelta(days=90),
        )
        db.session.add(link)
        db.session.commit()

    share_url = url_for('main.view_shared', token=token, _external=True)
    return jsonify({'url': share_url, 'token': token})


@main_bp.route('/shared/<token>')
def view_shared(token):
    """Vue publique d'un dossier partagé — aucune authentification requise."""
    link = SharedLink.query.filter_by(token=token).first_or_404()

    if link.expires_at and link.expires_at < utc_now():
        return render_template('main/shared_expired.html'), 410

    dossier = DossierCache.query.filter_by(idweb=link.idweb).first_or_404()

    from app.services.boamp_api import extract_lots_titulaires
    attribution = dossier.attribution
    lots_titulaires = extract_lots_titulaires(attribution) if attribution else []

    return render_template(
        'main/shared.html',
        dossier=dossier,
        attribution=attribution,
        lots_titulaires=lots_titulaires,
        token=token,
    )
