"""
Client API TED v3 (Tenders Electronic Daily — Journal Officiel de l'UE).
Récupère les appels d'offres et attributions européens pertinents pour Cohesity.

Documentation : https://developer.ted.europa.eu/docs
Endpoint       : POST https://api.ted.europa.eu/v3/notices/search
Auth           : header TED-API-Key (clé gratuite sur developer.ted.europa.eu)

Seuls les avis français (CY = FRA) sont récupérés.
Filtrage par mots-clés dans le titre + codes CPV IT/stockage/cybersécurité.

CPV pertinents :
  48710000 — Logiciels de sauvegarde / récupération
  48820000 — Serveurs
  72000000 — Services informatiques
  72300000 — Services de données
  48800000 — Systèmes d'information et serveurs
  72222300 — Services de technologies de l'information
  30233000 — Mémoires et lecteurs de supports

Format réel des champs TED v3 (vérifié sur l'API) :
  TI  — dict {lang_iso3_lower: str}  ex. {'fra': 'Titre...', 'eng': 'Title...'}
  AU  — dict {lang_iso3_lower: [str]} ex. {'fra': ['Acheteur SA']}
  PD  — str ISO date + tz  ex. '2025-04-14+02:00'  → on prend [:10]
  DT  — str date limite réponse (même format que PD)
  TD  — str type notice : '2'=AO, '3'=attribution, '7'=avis simplifié…
  PC  — list[str]  codes CPV
  ND  — str  identifiant unique (= publication-number)
  CY  — list[str]  ex. ['FRA']
  NUTS— list[str]  ex. ['FR10']
  PN  — str  référence acheteur
  links.html.FRA — URL vers la page française de l'avis
"""
import logging
import os
import time
import warnings
from datetime import timedelta

from app.utils import utc_now

import requests
import urllib3

logger = logging.getLogger(__name__)

from app.services import health as _health
from app.services.scoring import KEYWORD_WEIGHTS, cap_cpv_points

_SSL_VERIFY = os.environ.get('INSECURE_SSL', '').lower() not in ('1', 'true')

# Mapping ISO 3166-1 alpha-3 (TED) → alpha-2 (notre système)
ISO3_TO_ISO2: dict[str, str] = {
    'FRA': 'FR', 'ESP': 'ES', 'DEU': 'DE', 'BEL': 'BE', 'CHE': 'CH',
    'LUX': 'LU', 'NLD': 'NL', 'PRT': 'PT', 'AUT': 'AT', 'POL': 'PL',
    'SWE': 'SE', 'DNK': 'DK', 'FIN': 'FI', 'NOR': 'NO', 'GBR': 'GB',
    'IRL': 'IE', 'ITA': 'IT', 'GRC': 'GR', 'CZE': 'CZ', 'HUN': 'HU',
    'ROU': 'RO', 'SVK': 'SK', 'SVN': 'SI', 'HRV': 'HR', 'BGR': 'BG',
}

# Inverse : ISO2 → ISO3 pour construire les queries TED
ISO2_TO_ISO3: dict[str, str] = {v: k for k, v in ISO3_TO_ISO2.items()}
if not _SSL_VERIFY:
    warnings.filterwarnings('ignore', category=urllib3.exceptions.InsecureRequestWarning)

TED_SEARCH_URL = 'https://api.ted.europa.eu/v3/notices/search'

# Codes CPV IT/stockage/cyber pertinents pour Cohesity avec poids par niveau
# Format: code → (label, catégorie, poids)
# Catégories: 'haute' (+20), 'moyenne' (+15), 'contexte' (+10)
CPV_COHESITY_WEIGHTED: dict[str, tuple[str, str, int]] = {
    # ── Haute (cœur de métier Cohesity) ─────────────────────────────────────
    '48710000': ('Logiciels de sauvegarde / récupération',   'haute',    20),
    # ── Moyenne (infrastructure proche) ─────────────────────────────────────
    '48820000': ('Serveurs',                                 'moyenne',  15),
    '30233000': ('Mémoires et lecteurs de supports',         'moyenne',  15),
    '30233100': ('Unités de disques durs',                   'moyenne',  15),
    '30233141': ('Baies de stockage redondantes (RAID)',      'moyenne',  15),
    '48800000': ("Systèmes d'information et serveurs",       'moyenne',  15),
    '72212710': ('Services de développement SW sauvegarde',  'moyenne',  15),
    # ── Contexte (IT général / cyber) ────────────────────────────────────────
    '72000000': ('Services informatiques',                   'contexte', 10),
    '72300000': ('Services de données',                      'contexte', 10),
    '72222300': ("Services de technologies de l'information",'contexte', 10),
    '72253200': ('Services de support système',              'contexte', 10),
    '72611000': ('Services de support technique',            'contexte', 10),
    '48900000': ('Logiciels divers et systèmes informatiques','contexte', 10),
    '48000000': ("Logiciels et systèmes d'information",       'contexte', 10),
    '72310000': ('Services de traitement de données',        'contexte', 10),
}

# Liste complète pour le scoring (toutes catégories)
CPV_COHESITY: list[str] = list(CPV_COHESITY_WEIGHTED.keys())
CPV_LABELS: dict[str, str] = {k: v[0] for k, v in CPV_COHESITY_WEIGHTED.items()}

# Sous-ensemble utilisé dans la requête TED (codes validés par l'API TED v3)
# Limité aux codes réellement acceptés par le champ PC de l'API expert search
CPV_SEARCH: list[str] = [
    '48710000',  # Logiciels de sauvegarde / récupération
    '48820000',  # Serveurs
    '30233000',  # Mémoires et supports de stockage
    '48800000',  # Systèmes d'information et serveurs
    '72000000',  # Services informatiques
    '72300000',  # Services de données
    '72253200',  # Services de support système
]

# Préfixes CPV (4 ou 5 premiers chiffres, le plus long l'emporte) → poids pour les codes de famille non listés
# ex. 4871xxxx = famille sauvegarde logicielle
CPV_PREFIX_WEIGHTS: dict[str, tuple[str, int]] = {
    '4871': ('haute',    20),   # sauvegarde/récupération SW
    '4872': ('haute',    20),   # sécurité logicielle
    '30233': ('moyenne', 15),   # supports de stockage (30232xxx = imprimantes/périphériques : exclus)
    '4882': ('moyenne',  15),   # serveurs et matériel proche
    '7221': ('contexte', 10),   # services SW
    '7225': ('contexte', 10),   # services support
    '7226': ('contexte', 10),   # services réseau / infra
}

# Champs demandés à l'API TED (validés sur l'API v3)
TED_FIELDS = ['ND', 'TI', 'BT-21-Procedure', 'PD', 'DT', 'DS', 'AU', 'PC', 'NC', 'TD', 'notice-type', 'CY', 'RC', 'PR', 'links',
              'buyer-email', 'organisation-tel-buyer', 'DD']

# Types de documents TED → nature
# TD='2' = contract notice (AO), TD='3' = contract award (attribution)
# TD='7' = simplified contract notice, etc.
TD_ATTRIBUTION = {'3', '6', '13', '22', '29', '32'}
# eForms : champ 'notice-type' (can-standard, can-social, can-desg, can-tran…).
# can-modif = modification de contrat, pas une attribution.
NOTICE_TYPE_NOT_ATTRIBUTION = {'can-modif'}


def _is_attribution_notice(notice: dict) -> bool:
    """Avis d'attribution : TD legacy (3, 6…) ou notice-type eForms 'can-*'."""
    if str(notice.get('TD') or '') in TD_ATTRIBUTION:
        return True
    nt = str(notice.get('notice-type') or '').lower()
    return nt.startswith('can-') and nt not in NOTICE_TYPE_NOT_ATTRIBUTION


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _cpv_base(code: str) -> str:
    """Retourne le code CPV sans le chiffre de contrôle (48710000-2 → 48710000)."""
    return code.split('-')[0].strip()


def _get_api_key() -> str:
    try:
        from flask import current_app
        return current_app.config.get('TED_API_KEY', '')
    except RuntimeError:
        return os.environ.get('TED_API_KEY', '')


def _is_enabled() -> bool:
    try:
        from flask import current_app
        return current_app.config.get('TED_ENABLED', False)
    except RuntimeError:
        return os.environ.get('TED_ENABLED', 'false').lower() == 'true'


def _multilang(field, *lang_prefs) -> str:
    """
    Extrait une valeur depuis un champ multilingue TED.
    field = str | list | dict{lang: str|list}
    Préfère les langues dans lang_prefs, puis prend la première disponible.
    """
    if not field:
        return ''
    if isinstance(field, str):
        return field
    if isinstance(field, list):
        return str(field[0]) if field else ''
    if isinstance(field, dict):
        for lang in lang_prefs:
            val = field.get(lang)
            if val:
                return val[0] if isinstance(val, list) else str(val)
        # Fallback sur n'importe quelle langue
        for val in field.values():
            if val:
                return val[0] if isinstance(val, list) else str(val)
    return ''


def _fmt_date(d) -> str:
    """Normalise une date TED vers YYYY-MM-DD. Gère str, list et None."""
    if not d:
        return ''
    if isinstance(d, list):
        d = d[0] if d else ''
    return str(d)[:10]  # '2025-04-14+02:00' → '2025-04-14'


def _ted_url(notice: dict) -> str:
    """Retourne l'URL française de l'avis TED."""
    nd = notice.get('ND', '')
    # Préférer le lien direct html français
    links = notice.get('links') or {}
    fra_html = (links.get('html') or {}).get('FRA', '')
    if fra_html:
        return fra_html
    if nd:
        return f'https://ted.europa.eu/fr/notice/-/detail/{nd}'
    return ''


def _get_last_fetch_date() -> str:
    """
    Retourne la date du dernier refresh TED réussi (depuis AppConfig).
    Fallback : today - 180 jours (premier fetch complet).
    Format retourné : YYYYMMDD pour la requête TED.
    """
    try:
        from app.models import AppConfig
        row = AppConfig.query.filter_by(key='ted_last_fetch_date').first()
        if row and row.value:
            # Recul d'1 jour pour éviter les trous en cas de décalage horaire
            from datetime import datetime as _dt
            last = _dt.strptime(row.value, '%Y-%m-%d').date() - timedelta(days=1)
            return last.strftime('%Y%m%d')
    except Exception:
        pass
    return (utc_now().date() - timedelta(days=180)).strftime('%Y%m%d')


def _save_fetch_date() -> None:
    """Persiste la date du jour comme dernier refresh TED réussi."""
    try:
        from app.models import AppConfig
        from app import db
        from datetime import datetime as _dt
        today_str = utc_now().date().isoformat()
        row = AppConfig.query.filter_by(key='ted_last_fetch_date').first()
        if row:
            row.value = today_str
            row.updated_at = utc_now()
        else:
            db.session.add(AppConfig(key='ted_last_fetch_date', value=today_str))
        db.session.commit()
    except Exception as exc:
        logger.warning("Impossible de sauvegarder ted_last_fetch_date : %s", exc)


def _sanitize_kw(kw: str) -> str:
    """Nettoie un mot-clé pour l'API TED : retire les guillemets, limite à 40 chars."""
    return kw.replace('"', '').replace("'", '').strip()[:40]


def _build_ted_queries(country_iso2: str = 'FR') -> list[str]:
    """
    Construit une ou deux requêtes TED :
      - requête 1 : mots-clés globaux (haute + moyenne) + CPV
      - requête 2 : mots-clés spécifiques au pays (haute + moyenne), si différents

    Séparer les deux permet d'utiliser pleinement la limite de 20 mots-clés par
    requête sans mélanger global et pays dans un seul appel.

    country_iso2 : code ISO2 ('FR', 'ES', 'DE'…) ou 'EU' pour tous les pays UE.
    Retourne une liste de 1 ou 2 chaînes de requête.
    """
    since = (utc_now().date() - timedelta(days=15)).strftime('%Y%m%d')
    cpv_clause = ' OR '.join(f'PC = {cpv}' for cpv in CPV_SEARCH)
    iso3 = ISO2_TO_ISO3.get(country_iso2.upper(), 'FRA') if country_iso2 != 'EU' else None

    def _suffix() -> str:
        if iso3:
            return f'AND CY = {iso3} AND PD >= {since}'
        return f'AND PD >= {since}'

    def _kws_to_clause(kws_raw: list[str], limit: int = 20) -> str:
        seen: set[str] = set()
        kws_clean: list[str] = []
        for kw in kws_raw:
            s = _sanitize_kw(kw)
            if s and s.lower() not in seen:
                seen.add(s.lower())
                kws_clean.append(s)
            if len(kws_clean) >= limit:
                break
        return ' OR '.join(f'TI ~ "{kw}"' for kw in kws_clean)

    try:
        from app.services.keywords import get_scoring_keywords, get_search_keywords
        global_scoring = get_scoring_keywords(country=None)
        global_search  = get_search_keywords(country=None)
        country_search = get_search_keywords(country=country_iso2 if country_iso2 != 'EU' else None)
    except Exception:
        global_scoring = {'haute': ['Cohesity'], 'moyenne': ['Veeam', 'Commvault', 'Rubrik']}
        global_search  = ['backup', 'ransomware']
        country_search = global_search

    # Requête 1 : scoring globaux (haute+moyenne) + search globaux + CPV
    global_kws = (global_scoring.get('haute', [])
                  + global_scoring.get('moyenne', [])
                  + global_search)
    kw_clause1 = _kws_to_clause(global_kws)
    content1   = f'({kw_clause1} OR {cpv_clause})' if kw_clause1 else f'({cpv_clause})'
    queries = [f'{content1} {_suffix()}']

    # Requête 2 : mots-clés pays uniquement (absents des globaux)
    if country_iso2 != 'EU':
        global_set       = {kw.lower() for kw in global_kws}
        country_only_kws = [kw for kw in country_search if kw.lower() not in global_set]
        if country_only_kws:
            kw_clause2 = _kws_to_clause(country_only_kws)
            if kw_clause2:
                queries.append(f'({kw_clause2}) {_suffix()}')

    return queries


# ─── Scoring TED ─────────────────────────────────────────────────────────────

def _cpv_contributions(notice_cpvs) -> list[dict]:
    """
    Points apportés par les codes CPV d'un avis (avant plafonnement) :
    correspondance exacte, sinon préfixe le plus long (un seul compte par préfixe).
    """
    out: list[dict] = []
    seen_prefixes: set[str] = set()
    prefixes = sorted(CPV_PREFIX_WEIGHTS, key=len, reverse=True)
    for cpv in sorted(set(notice_cpvs)):
        if cpv in CPV_COHESITY_WEIGHTED:
            label, cat, pts = CPV_COHESITY_WEIGHTED[cpv]
        else:
            prefix = next((p for p in prefixes if cpv.startswith(p)), None)
            if prefix is None or prefix in seen_prefixes:
                continue
            seen_prefixes.add(prefix)
            cat, pts = CPV_PREFIX_WEIGHTS[prefix]
            label = cpv
        out.append({'cpv': cpv, 'label': label, 'category': cat, 'pts': pts})
    return out


def compute_ted_score(record: dict) -> tuple[int, list[str]]:
    """
    Calcule le score de pertinence Cohesity et liste les déclencheurs pour
    un avis TED normalisé.

    Déclencheurs possibles :
      - Mot-clé de scoring trouvé dans le titre   → poids identique à BOAMP
      - Mot-clé de recherche (non scoring) dans le titre → ajout sans points sup.
      - Code CPV Cohesity présent dans l'avis     → pondération hiérarchisée

    Le résultat est stocké dans mots_cles_matches exactement comme pour BOAMP,
    avec les entrées CPV préfixées "CPV XXXXXXXX — label" pour que le template
    puisse les distinguer.

    Les mots-clés globaux + spécifiques au pays du dossier sont combinés.
    """
    country = (record.get('country') or '').upper() or None
    try:
        from app.services.keywords import get_scoring_keywords, get_search_keywords
        kws = get_scoring_keywords(country=country)
        search_kws = get_search_keywords(country=country)
    except Exception:
        kws = {
            'haute':    ['sauvegarde', 'backup', 'ransomware', 'PRA', 'PCA'],
            'moyenne':  ['stockage', 'NAS', 'cloud', 'infogérance'],
            'contexte': ['cybersécurité', 'continuité', 'archivage'],
        }
        search_kws = ['sauvegarde', 'backup', 'stockage', 'cybersécurité', 'Cohesity']

    title = (record.get('objet_marche') or '').lower()

    # CPV codes présents dans cet avis (descripteur_libelle = "48710000, 48820000")
    cpv_field = record.get('descripteur_libelle') or ''
    notice_cpvs = {_cpv_base(c) for c in cpv_field.split(',') if c.strip()}

    score = 0
    triggers: list[str] = []
    seen_kws: set[str] = set()

    # Mots-clés de scoring (même logique que scoring.py)
    weights = KEYWORD_WEIGHTS
    for category, weight in weights.items():
        for kw in kws.get(category, []):
            if kw.lower() in title and kw not in seen_kws:
                score += weight
                triggers.append(kw)
                seen_kws.add(kw)

    # Mots-clés de recherche présents dans le titre (pas déjà comptés)
    for kw in search_kws:
        if kw.lower() in title and kw not in seen_kws:
            triggers.append(kw)
            seen_kws.add(kw)

    # Bonus diversité (≥ 4 mots-clés texte)
    if len(seen_kws) >= 4:
        score += 10

    # Codes CPV Cohesity présents dans l'avis — poids hiérarchisés, plafonnés
    # quand aucun mot-clé n'apparaît dans le titre
    for c in cap_cpv_points(_cpv_contributions(notice_cpvs), has_keyword=bool(seen_kws)):
        if c['pts']:
            triggers.append(f"CPV {c['cpv']} — {c['label']}")
            score += c['pts']

    return min(score, 100), triggers


def explain_ted_score(record: dict) -> list[dict]:
    """
    Retourne la liste détaillée des déclencheurs pour un avis TED normalisé.

    Même format que explain_score() de scoring.py, avec en plus les entrées CPV :
      {
        'keyword'  : str,           # ex. 'sauvegarde' ou 'CPV 48710000'
        'field'    : str,           # 'Titre' ou 'Codes CPV'
        'field_key': str,           # 'objet_marche' ou 'cpv'
        'excerpt'  : str,           # extrait de texte ou label CPV complet
        'category' : str,           # 'haute'|'moyenne'|'contexte'|'cpv'
        'weight'   : int,
      }
    """
    country = (record.get('country') or '').upper() or None
    try:
        from app.services.keywords import get_scoring_keywords, get_search_keywords
        kws = get_scoring_keywords(country=country)
        search_kws = get_search_keywords(country=country)
    except Exception:
        kws = {'haute': [], 'moyenne': [], 'contexte': []}
        search_kws = []

    title = record.get('objet_marche') or ''
    title_lower = title.lower()

    cpv_field = record.get('descripteur_libelle') or ''
    notice_cpvs = [_cpv_base(c) for c in cpv_field.split(',') if c.strip()]

    results: list[dict] = []
    seen_kws: set[str] = set()

    # Mots-clés de scoring dans le titre
    weights = KEYWORD_WEIGHTS
    for category, weight in weights.items():
        for kw in kws.get(category, []):
            kw_lower = kw.lower()
            pos = title_lower.find(kw_lower)
            if pos != -1 and kw_lower not in seen_kws:
                seen_kws.add(kw_lower)
                start = max(0, pos - 35)
                end   = min(len(title), pos + len(kw) + 35)
                excerpt = title[start:end]
                if start > 0:
                    excerpt = '…' + excerpt
                if end < len(title):
                    excerpt += '…'
                results.append({
                    'keyword'  : kw,
                    'field'    : 'Titre',
                    'field_key': 'objet_marche',
                    'excerpt'  : excerpt,
                    'category' : category,
                    'weight'   : weight,
                })

    # Mots-clés de recherche présents dans le titre (non scoring)
    for kw in search_kws:
        kw_lower = kw.lower()
        pos = title_lower.find(kw_lower)
        if pos != -1 and kw_lower not in seen_kws:
            seen_kws.add(kw_lower)
            start = max(0, pos - 35)
            end   = min(len(title), pos + len(kw) + 35)
            excerpt = title[start:end]
            if start > 0:
                excerpt = '…' + excerpt
            if end < len(title):
                excerpt += '…'
            results.append({
                'keyword'  : kw,
                'field'    : 'Titre',
                'field_key': 'objet_marche',
                'excerpt'  : excerpt,
                'category' : 'search',
                'weight'   : 0,
            })

    # Codes CPV Cohesity présents dans l'avis — mêmes règles que compute_ted_score
    for c in cap_cpv_points(_cpv_contributions(notice_cpvs), has_keyword=bool(seen_kws)):
        if c['pts']:
            results.append({
                'keyword'  : f"CPV {c['cpv']}",
                'field'    : 'Codes CPV',
                'field_key': 'cpv',
                'excerpt'  : c['label'],
                'category' : c['category'],
                'weight'   : c['pts'],
            })

    return results


# ─── Normalisation ────────────────────────────────────────────────────────────

def _normalize_ted_record(notice: dict) -> dict:
    """
    Normalise un avis TED vers le format homogène utilisé par le scheduler.

    Champs réels TED v3 (vérifiés) :
      BT-21-Procedure — titre officiel de la procédure {fra: str, eng: str, ...}
      TI              — titre avec préfixe pays+CPV (moins précis)
      AU              — acheteur {fra: [str], ...}
      RC              — code région ex. ['FR10', '00']
      DS              — date de soumission / signature (selon type)
      DT              — deadline de réponse
    """
    nd = notice.get('ND', '')

    # Pays : CY = ['FRA'] ou ['ESP'] etc. → ISO2
    cy = notice.get('CY', [])
    iso3 = cy[0] if isinstance(cy, list) and cy else (cy if isinstance(cy, str) else 'FRA')
    country_iso2 = ISO3_TO_ISO2.get(str(iso3).upper(), 'FR')

    # Titre : BT-21-Procedure est le titre pur, TI contient le préfixe pays/CPV
    bt21 = notice.get('BT-21-Procedure') or {}
    title = _multilang(bt21, 'fra', 'eng') if bt21 else ''
    if not title:
        # Fallback sur TI en nettoyant le préfixe "France – Catégorie – Titre"
        raw_ti = _multilang(notice.get('TI'), 'fra', 'eng')
        parts = raw_ti.split(' – ')
        title = parts[-1].strip() if len(parts) >= 2 else raw_ti

    # Acheteur
    acheteur = _multilang(notice.get('AU'), 'fra', 'eng')

    # Type de document → nature
    is_attribution = _is_attribution_notice(notice)
    nature = 'ATTRIBUTION' if is_attribution else 'APPEL_OFFRE'

    # CPV
    pc = notice.get('PC', [])
    # Normaliser les codes CPV : retirer le chiffre de contrôle (48710000-2 → 48710000)
    pc_norm = [_cpv_base(c) for c in pc] if isinstance(pc, list) else []
    cpv_str = ', '.join(dict.fromkeys(pc_norm)) if pc_norm else str(pc or '')

    # Région (RC = ex. ['FR10', '00'] — '00' = national)
    rc = notice.get('RC', [])
    rc_str = rc[0] if isinstance(rc, list) and rc else str(rc or '')
    # Extraire un département approx depuis le code région NUTS (FR10→'10', FR211→'21')
    dept = ''
    if rc_str.startswith('FR') and len(rc_str) >= 4:
        dept = rc_str[2:4]

    # Deadline réponse : uniquement DT (DS = date signature, pas pertinent)
    deadline = _fmt_date(notice.get('DT'))

    # Contact
    email_raw = notice.get('buyer-email') or []
    contact_email = email_raw[0] if isinstance(email_raw, list) and email_raw else (email_raw or '')
    tel_raw = notice.get('organisation-tel-buyer') or []
    contact_tel = tel_raw[0] if isinstance(tel_raw, list) and tel_raw else (tel_raw or '')

    # Durée du marché : champ DD = nombre de mois (entier) — peut être une date ou liste
    dd = notice.get('DD')
    if isinstance(dd, list):
        dd = dd[0] if dd else None
    try:
        duration_value = str(int(dd)) if dd is not None else None
    except (ValueError, TypeError):
        duration_value = None
    duration_unit  = 'MONTH' if duration_value else None

    return {
        'idweb':                f'TED-{nd}',
        'country':              country_iso2,
        'reference_boamp':      nd,
        'etat':                 'INITIAL',
        'nature':               nature,
        'type_marche':          str(notice.get('NC') or ''),
        'descripteur_libelle':  cpv_str,
        'famille_denomination': cpv_str,
        'acheteur_nom':         acheteur,
        'acheteur_siret':       '',
        'objet_marche':         title,
        'code_departement':     dept,
        'lieu_execution':       rc_str,
        'dateparution':         _fmt_date(notice.get('PD')),
        'datelimitereponse':    deadline,
        'urlgravure':           _ted_url(notice),
        'contact_email':        contact_email,
        'donnees':              {'contact_tel': contact_tel} if contact_tel else None,
        'montant':              '',
        '_ted_nd':              nd,
        '_ted_is_attribution':  is_attribution,
        'duration_value':       duration_value,
        'duration_unit':        duration_unit,
    }


# ─── Requête API ──────────────────────────────────────────────────────────────

def _search_ted(query: str, page: int = 1, limit: int = 100) -> list[dict]:
    """Requête POST vers l'API TED v3. Retourne les résultats normalisés."""
    api_key = _get_api_key()
    headers = {'Content-Type': 'application/json'}
    if api_key:
        headers['TED-API-Key'] = api_key

    payload = {
        'query':  query,
        'fields': TED_FIELDS,
        'page':   page,
        'limit':  limit,
    }

    try:
        resp = requests.post(
            TED_SEARCH_URL,
            json=payload,
            headers=headers,
            timeout=30,
            verify=_SSL_VERIFY,
        )
        if not resp.ok:
            try:
                body = resp.json()
            except Exception:
                body = resp.text[:500]
            logger.error("Erreur API TED : %s %s — réponse : %s", resp.status_code, resp.reason, body)
            _health.note_error('TED', f"HTTP {resp.status_code} {resp.reason}")
            return []
        notices = resp.json().get('notices', [])
        return [_normalize_ted_record(n) for n in notices]
    except requests.RequestException as exc:
        logger.error("Erreur API TED : %s", exc)
        _health.note_error('TED', exc)
        return []


def fetch_ted_records(country_iso2: str = 'FR') -> list[dict]:
    """
    Récupère tous les avis TED pertinents pour un pays (avec pagination).
    Lance deux requêtes : une avec les mots-clés globaux + CPV, une avec les
    mots-clés spécifiques au pays. Les résultats sont dédupliqués par idweb.
    country_iso2 : 'FR', 'ES', 'DE'… ou 'EU' pour tous les pays.
    Retourne une liste de records normalisés prêts pour le scheduler.
    """
    if not _is_enabled():
        logger.info("TED désactivé (TED_ENABLED=False)")
        return []

    queries = _build_ted_queries(country_iso2)
    all_records: list[dict] = []

    for q_idx, query in enumerate(queries, 1):
        label = 'globale' if q_idx == 1 else 'pays'
        logger.info("TED [%s] requête %d/%d (%s, %d chars) : %s",
                    country_iso2, q_idx, len(queries), label, len(query), query)

        page = 1
        while True:
            records = _search_ted(query, page=page, limit=100)
            if not records:
                break
            all_records.extend(records)
            logger.info("TED [%s] req.%d page %d : +%d avis (total cumulé %d)",
                        country_iso2, q_idx, page, len(records), len(all_records))

            if len(records) < 100 or len(all_records) >= 2000:
                break
            page += 1
            time.sleep(0.3)

        time.sleep(0.3)  # pause entre les deux requêtes

    # Dédupliquer par idweb (conserve la première occurrence)
    seen: set[str] = set()
    unique = [r for r in all_records if r['idweb'] not in seen and not seen.add(r['idweb'])]  # type: ignore[func-returns-value]

    logger.info("TED [%s] : %d avis uniques récupérés (%d requête(s))",
                country_iso2, len(unique), len(queries))
    return unique


def fetch_ted_duration(idweb: str) -> tuple:
    """
    Récupère la durée du marché depuis l'API TED pour un idweb donné (ex. 'TED-2025/S 024-069846').
    Utilisé comme fallback quand duree_marche_valeur n'est pas encore en base.
    Retourne (duration_value, duration_unit) ou (None, None).
    """
    if not idweb.startswith('TED-'):
        return None, None
    nd = idweb[4:]
    try:
        api_key = _get_api_key()
        headers = {'Content-Type': 'application/json'}
        if api_key:
            headers['TED-API-Key'] = api_key
        resp = requests.post(
            TED_SEARCH_URL,
            json={'query': f'ND = {nd}', 'fields': ['ND', 'DD'], 'page': 1, 'limit': 1},
            headers=headers,
            timeout=10,
            verify=_SSL_VERIFY,
        )
        resp.raise_for_status()
        notices = resp.json().get('notices', [])
        if notices:
            dd = notices[0].get('DD')
            if isinstance(dd, list):
                dd = dd[0] if dd else None
            try:
                if dd is not None:
                    return str(int(dd)), 'MONTH'
            except (ValueError, TypeError):
                pass
    except Exception:
        pass
    return None, None
