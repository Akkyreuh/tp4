from datetime import datetime, timedelta
import json
import logging
import os
import shutil
import sys

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Étape 2 — En-tête et paramètres du DAG
# ---------------------------------------------------------------------------

default_args = {
    "owner": "ars-occitanie",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

# ---------------------------------------------------------------------------
# Étape 4 — collecter_donnees_sursaud
# ---------------------------------------------------------------------------

def collecter_donnees_ias(**context) -> str:
    """Télécharge les CSV IAS® et retourne le chemin du fichier JSON créé."""
    semaine = (
        f"{context['execution_date'].year}-"
        f"S{context['execution_date'].isocalendar()[1]:02d}"
    )
    archive_path = Variable.get("archive_base_path", default_var="/data/ars")
    output_dir = f"{archive_path}/raw"

    sys.path.insert(0, "/opt/airflow/scripts")
    from collecte_ias import (
        DATASETS_IAS, telecharger_csv_ias, filtrer_semaine,
        agreger_semaine, sauvegarder_donnees,
    )

    resultats = {}
    for syndrome, url in DATASETS_IAS.items():
        rows_all = telecharger_csv_ias(url)
        rows_sem = filtrer_semaine(rows_all, semaine)
        resultats[syndrome] = agreger_semaine(rows_sem, syndrome, semaine)

    return sauvegarder_donnees(resultats, semaine, output_dir)


# ---------------------------------------------------------------------------
# Étape 5 — archiver_local et verifier_archive
# ---------------------------------------------------------------------------

def archiver_local(**context) -> str:
    """Organise le fichier brut dans la structure d'archivage partitionnée."""
    semaine = (
        f"{context['execution_date'].year}-"
        f"S{context['execution_date'].isocalendar()[1]:02d}"
    )
    annee = semaine.split("-")[0]
    num_sem = semaine.split("-")[1]

    chemin_source = context["task_instance"].xcom_pull(
        task_ids="collecte.collecter_donnees_sursaud"
    )

    archive_dir = f"/data/ars/raw/{annee}/{num_sem}"
    os.makedirs(archive_dir, exist_ok=True)

    chemin_dest = f"{archive_dir}/sursaud_{semaine}.json"
    shutil.copy2(chemin_source, chemin_dest)

    print(f"ARCHIVE_OK:{chemin_dest}")
    return chemin_dest


def verifier_archive(**context) -> bool:
    """Vérifie que le fichier d'archive existe et n'est pas vide."""
    semaine = (
        f"{context['execution_date'].year}-"
        f"S{context['execution_date'].isocalendar()[1]:02d}"
    )
    annee = semaine.split("-")[0]
    num_sem = semaine.split("-")[1]

    chemin = f"/data/ars/raw/{annee}/{num_sem}/sursaud_{semaine}.json"

    if not os.path.exists(chemin):
        raise FileNotFoundError(f"Archive manquante : {chemin}")

    taille = os.path.getsize(chemin)
    if taille == 0:
        raise ValueError(f"Archive vide : {chemin}")

    print(f"ARCHIVE_VALIDE:{chemin} ({taille} octets)")
    return True


# ---------------------------------------------------------------------------
# Étape 6 — calculer_indicateurs_epidemiques
# ---------------------------------------------------------------------------

def calculer_indicateurs_epidemiques(**context) -> None:
    """Calcule les indicateurs épidémiques et les sauvegarde en JSON."""
    sys.path.insert(0, "/opt/airflow/scripts")
    from calcul_indicateurs import (
        calculer_zscore, classifier_statut_ias,
        classifier_statut_zscore, classifier_statut_final,
        calculer_r0_simplifie,
    )

    semaine = (
        f"{context['execution_date'].year}-"
        f"S{context['execution_date'].isocalendar()[1]:02d}"
    )
    annee = semaine.split("-")[0]
    num_sem = semaine.split("-")[1]

    chemin_brut = f"/data/ars/raw/{annee}/{num_sem}/sursaud_{semaine}.json"
    with open(chemin_brut, encoding="utf-8") as f:
        donnees_brutes = json.load(f)

    hook = PostgresHook(postgres_conn_id="postgres_ars")

    seuil_alerte_z = float(Variable.get("seuil_alerte_zscore", default_var="1.5"))
    seuil_urgence_z = float(Variable.get("seuil_urgence_zscore", default_var="3.0"))

    indicateurs = []

    for syndrome, data in donnees_brutes.get("syndromes", {}).items():
        valeur_ias = data.get("valeur_ias")
        if valeur_ias is None:
            logger.warning(f"[{syndrome}] valeur_ias manquante, syndrome ignoré")
            continue

        seuil_min = data.get("seuil_min")
        seuil_max = data.get("seuil_max")
        historique_dict = data.get("historique", {})
        historique_vals = [v for v in historique_dict.values() if v is not None]

        z_score = calculer_zscore(valeur_ias, historique_vals)

        statut_ias = classifier_statut_ias(valeur_ias, seuil_min, seuil_max)
        statut_z = classifier_statut_zscore(z_score, seuil_alerte_z, seuil_urgence_z)
        statut = classifier_statut_final(statut_ias, statut_z)

        # Récupère les 4 dernières valeurs hebdomadaires pour le R0
        rows = hook.get_records(
            """
            SELECT valeur_ias FROM donnees_hebdomadaires
            WHERE syndrome = %s
            ORDER BY annee DESC, numero_semaine DESC
            LIMIT 4
            """,
            parameters=(syndrome,),
        )
        series_hbd = [float(r[0]) for r in reversed(rows)] + [valeur_ias]

        # Durée infectieuse selon le syndrome
        duree_rows = hook.get_records(
            "SELECT duree_infectieuse_jours FROM syndromes WHERE code = %s",
            parameters=(syndrome,),
        )
        duree = int(duree_rows[0][0]) if duree_rows else 5

        r0 = calculer_r0_simplifie(series_hbd, duree_infectieuse=duree)
        nb_saisons = len([v for v in historique_vals if v is not None])

        indicateurs.append({
            "semaine": semaine,
            "syndrome": syndrome,
            "valeur_ias": valeur_ias,
            "seuil_min": seuil_min,
            "seuil_max": seuil_max,
            "nb_jours": data.get("nb_jours", 0),
            "z_score": z_score,
            "r0_estime": r0,
            "nb_saisons_reference": nb_saisons,
            "statut": statut,
            "statut_ias": statut_ias,
            "statut_zscore": statut_z,
        })

    # Sauvegarde des indicateurs calculés
    indicateurs_dir = f"/data/ars/indicateurs"
    os.makedirs(indicateurs_dir, exist_ok=True)
    chemin_ind = f"{indicateurs_dir}/indicateurs_{semaine}.json"
    with open(chemin_ind, "w", encoding="utf-8") as f:
        json.dump(indicateurs, f, ensure_ascii=False, indent=2)

    logger.info(f"{len(indicateurs)} indicateurs calculés pour {semaine}")
    print(f"INDICATEURS_OK:{chemin_ind}")


# ---------------------------------------------------------------------------
# Étape 7 — inserer_donnees_postgres
# ---------------------------------------------------------------------------

def inserer_donnees_postgres(**context) -> None:
    """
    Insère les données hebdomadaires et les indicateurs dans PostgreSQL.
    Utilise ON CONFLICT DO UPDATE pour garantir l'idempotence.
    """
    semaine: str = context["templates_dict"]["semaine"]
    annee, num_sem = semaine.split("-")

    with open(f"/data/ars/raw/{annee}/{num_sem}/sursaud_{semaine}.json") as f:
        donnees_brutes = json.load(f)

    with open(f"/data/ars/indicateurs/indicateurs_{semaine}.json") as f:
        indicateurs = json.load(f)

    hook = PostgresHook(postgres_conn_id="postgres_ars")

    sql_donnees = """
        INSERT INTO donnees_hebdomadaires
            (semaine, syndrome, valeur_ias, seuil_min_saison, seuil_max_saison, nb_jours_donnees)
        VALUES
            (%(semaine)s, %(syndrome)s, %(valeur_ias)s, %(seuil_min)s, %(seuil_max)s, %(nb_jours)s)
        ON CONFLICT (semaine, syndrome) DO UPDATE SET
            valeur_ias       = EXCLUDED.valeur_ias,
            seuil_min_saison = EXCLUDED.seuil_min_saison,
            seuil_max_saison = EXCLUDED.seuil_max_saison,
            nb_jours_donnees = EXCLUDED.nb_jours_donnees,
            updated_at       = CURRENT_TIMESTAMP;
    """

    sql_indicateurs = """
        INSERT INTO indicateurs_epidemiques
            (semaine, syndrome, valeur_ias, z_score, r0_estime,
             nb_saisons_reference, statut, statut_ias, statut_zscore)
        VALUES
            (%(semaine)s, %(syndrome)s, %(valeur_ias)s, %(z_score)s, %(r0_estime)s,
             %(nb_saisons_reference)s, %(statut)s, %(statut_ias)s, %(statut_zscore)s)
        ON CONFLICT (semaine, syndrome) DO UPDATE SET
            valeur_ias           = EXCLUDED.valeur_ias,
            z_score              = EXCLUDED.z_score,
            r0_estime            = EXCLUDED.r0_estime,
            nb_saisons_reference = EXCLUDED.nb_saisons_reference,
            statut               = EXCLUDED.statut,
            statut_ias           = EXCLUDED.statut_ias,
            statut_zscore        = EXCLUDED.statut_zscore,
            updated_at           = CURRENT_TIMESTAMP;
    """

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            for syndrome, data in donnees_brutes.get("syndromes", {}).items():
                if data.get("valeur_ias") is None:
                    logger.warning(f"[{syndrome}] valeur_ias manquante pour {semaine}, insertion ignorée")
                    continue
                cur.execute(sql_donnees, {
                    "semaine": semaine,
                    "syndrome": syndrome,
                    "valeur_ias": data.get("valeur_ias"),
                    "seuil_min": data.get("seuil_min"),
                    "seuil_max": data.get("seuil_max"),
                    "nb_jours": data.get("nb_jours", 0),
                })
            for indicateur in indicateurs:
                if indicateur.get("valeur_ias") is None:
                    logger.warning(f"[{indicateur.get('syndrome')}] valeur_ias manquante, indicateur ignoré")
                    continue
                cur.execute(sql_indicateurs, indicateur)
        conn.commit()

    logger.info(f"{len(indicateurs)} indicateurs insérés/mis à jour pour la semaine {semaine}")


# ---------------------------------------------------------------------------
# Étape 8 — evaluer_situation_epidemique (BranchPythonOperator)
# ---------------------------------------------------------------------------

def evaluer_situation_epidemique(**context) -> str:
    """
    Lit les indicateurs de la semaine depuis PostgreSQL et détermine le chemin
    d'exécution selon la situation épidémique la plus sévère observée.
    Returns: task_id de la branche à exécuter
    """
    semaine: str = context["templates_dict"]["semaine"]
    hook = PostgresHook(postgres_conn_id="postgres_ars")

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT statut,
                       COUNT(DISTINCT syndrome) AS nb_syndromes,
                       ARRAY_AGG(DISTINCT syndrome) AS syndromes
                FROM indicateurs_epidemiques
                WHERE semaine = %s
                GROUP BY statut
            """, (semaine,))
            resultats = {row[0]: {"nb": row[1], "syndromes": row[2]} for row in cur.fetchall()}

    nb_urgence = resultats.get("URGENCE", {}).get("nb", 0)
    nb_alerte = resultats.get("ALERTE", {}).get("nb", 0)
    syndromes_urgence = resultats.get("URGENCE", {}).get("syndromes", [])
    syndromes_alerte = resultats.get("ALERTE", {}).get("syndromes", [])

    context["task_instance"].xcom_push(key="nb_urgence", value=nb_urgence)
    context["task_instance"].xcom_push(key="nb_alerte", value=nb_alerte)
    context["task_instance"].xcom_push(key="syndromes_urgence", value=syndromes_urgence)
    context["task_instance"].xcom_push(key="syndromes_alerte", value=syndromes_alerte)

    logger.info(f"Semaine {semaine}: {nb_urgence} syndromes URGENCE, {nb_alerte} syndromes ALERTE")

    if nb_urgence > 0:
        return "declencher_alerte_ars"
    elif nb_alerte > 0:
        return "envoyer_bulletin_surveillance"
    else:
        return "confirmer_situation_normale"


def declencher_alerte_ars(**context: object) -> None:
    syndromes = context["task_instance"].xcom_pull(
        task_ids="evaluer_situation_epidemique", key="syndromes_urgence"
    )
    logger.critical(f"ALERTE ARS DÉCLENCHÉE — Syndromes en URGENCE : {syndromes}")


def envoyer_bulletin_surveillance(**context: object) -> None:
    syndromes = context["task_instance"].xcom_pull(
        task_ids="evaluer_situation_epidemique", key="syndromes_alerte"
    )
    logger.warning(f"Bulletin de surveillance envoyé — Syndromes en ALERTE : {syndromes}")


def confirmer_situation_normale(**context: object) -> None:
    logger.info("Situation épidémiologique normale en Occitanie — aucune action requise")


# ---------------------------------------------------------------------------
# Étape 9 — generer_rapport_hebdomadaire
# ---------------------------------------------------------------------------

def generer_rapport_hebdomadaire(**context) -> None:
    """
    Génère le rapport hebdomadaire de surveillance épidémiologique.
    S'exécute quelle que soit la branche empruntée.
    """
    semaine: str = context["templates_dict"]["semaine"]
    hook = PostgresHook(postgres_conn_id="postgres_ars")

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT ie.syndrome, ie.valeur_ias,
                       ie.z_score, ie.r0_estime, ie.statut,
                       ie.nb_saisons_reference
                FROM indicateurs_epidemiques ie
                WHERE ie.semaine = %s
                ORDER BY ie.statut DESC, ie.valeur_ias DESC
            """, (semaine,))
            indicateurs = cur.fetchall()

    statuts = [row[4] for row in indicateurs]
    if "URGENCE" in statuts:
        situation_globale = "URGENCE"
    elif "ALERTE" in statuts:
        situation_globale = "ALERTE"
    else:
        situation_globale = "NORMAL"

    syndromes_urgence = {row[0] for row in indicateurs if row[4] == "URGENCE"}
    syndromes_alerte = {row[0] for row in indicateurs if row[4] == "ALERTE"}

    recommandations_par_niveau = {
        "URGENCE": [
            "Activation du plan de réponse épidémique régional",
            "Renforcement des équipes de surveillance dans les services d'urgences",
            "Communication renforcée auprès des professionnels de santé libéraux",
            "Notification immédiate à Santé Publique France et au Ministère de la Santé",
        ],
        "ALERTE": [
            "Surveillance renforcée des indicateurs pour les 48h suivantes",
            "Envoi d'un bulletin de surveillance aux partenaires de santé",
            "Vérification des capacités d'accueil des services d'urgences",
        ],
        "NORMAL": [
            "Maintien de la surveillance standard",
            "Prochain point épidémiologique dans 7 jours",
        ],
    }

    rapport = {
        "semaine": semaine,
        "region": "Occitanie",
        "code_region": "76",
        "date_generation": datetime.utcnow().isoformat(),
        "situation_globale": situation_globale,
        "nb_departements_surveilles": 13,
        "departements_en_urgence": [{"code": s} for s in syndromes_urgence],
        "departements_en_alerte": [{"code": s} for s in syndromes_alerte],
        "indicateurs": [
            {
                "syndrome": row[0],
                "valeur_ias": row[1],
                "z_score": row[2],
                "r0_estime": row[3],
                "statut": row[4],
            }
            for row in indicateurs
        ],
        "recommandations": recommandations_par_niveau[situation_globale],
        "genere_par": "ars_epidemio_dag v1.0",
        "pipeline_version": "2.8",
    }

    annee = semaine.split("-")[0]
    num_sem = semaine.split("-")[1]
    local_path = f"/data/ars/rapports/{annee}/{num_sem}/rapport_{semaine}.json"
    os.makedirs(os.path.dirname(local_path), exist_ok=True)

    with open(local_path, "w", encoding="utf-8") as f:
        json.dump(rapport, f, ensure_ascii=False, indent=2)

    hook2 = PostgresHook(postgres_conn_id="postgres_ars")
    with hook2.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO rapports_ars
                    (semaine, situation_globale, nb_depts_alerte, nb_depts_urgence,
                     rapport_json, chemin_local)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (semaine) DO UPDATE SET
                    situation_globale = EXCLUDED.situation_globale,
                    nb_depts_alerte   = EXCLUDED.nb_depts_alerte,
                    nb_depts_urgence  = EXCLUDED.nb_depts_urgence,
                    rapport_json      = EXCLUDED.rapport_json,
                    chemin_local      = EXCLUDED.chemin_local,
                    updated_at        = CURRENT_TIMESTAMP
            """, (
                semaine, situation_globale,
                len(syndromes_alerte), len(syndromes_urgence),
                json.dumps(rapport, ensure_ascii=False),
                local_path,
            ))
        conn.commit()

    logger.info(f"Rapport {semaine} généré — Statut : {situation_globale}")


# ---------------------------------------------------------------------------
# Définition du DAG
# ---------------------------------------------------------------------------

with DAG(
    dag_id="ars_epidemio_dag",
    default_args=default_args,
    description="Pipeline surveillance épidémiologique ARS Occitanie",
    schedule_interval="0 6 * * 1",  # Tous les lundis à 6h UTC
    start_date=datetime(2024, 1, 1),
    catchup=True,
    max_active_runs=1,
    tags=["sante-publique", "epidemio", "docker-compose"],
) as dag:

    # Étape 3 — Initialisation de la base de données (PostgresOperator)
    init_base_donnees = PostgresOperator(
        task_id="init_base_donnees",
        postgres_conn_id="postgres_ars",
        sql="sql/init_ars_epidemio.sql",
        autocommit=True,
    )

    # TaskGroup : collecte — Étape 4
    with TaskGroup(group_id="collecte") as tg_collecte:
        collecter_sursaud = PythonOperator(
            task_id="collecter_donnees_sursaud",
            python_callable=collecter_donnees_ias,
            provide_context=True,
        )

    # TaskGroup : persistance_brute — Étape 5
    with TaskGroup(group_id="persistance_brute") as tg_persistance_brute:
        archiver = PythonOperator(
            task_id="archiver_local",
            python_callable=archiver_local,
            provide_context=True,
        )
        verifier = PythonOperator(
            task_id="verifier_archive",
            python_callable=verifier_archive,
            provide_context=True,
        )
        archiver >> verifier

    # TaskGroup : traitement — Étape 6
    with TaskGroup(group_id="traitement") as tg_traitement:
        calculer = PythonOperator(
            task_id="calculer_indicateurs_epidemiques",
            python_callable=calculer_indicateurs_epidemiques,
            provide_context=True,
        )

    # TaskGroup : persistance_operationnelle — Étape 7
    with TaskGroup(group_id="persistance_operationnelle") as tg_persistance_op:
        inserer_postgres = PythonOperator(
            task_id="inserer_donnees_postgres",
            python_callable=inserer_donnees_postgres,
            templates_dict={
                "semaine": "{{ execution_date.year }}-S{{ '%02d' % execution_date.isocalendar()[1] }}",
            },
            provide_context=True,
        )

    # Étape 8 — BranchPythonOperator
    evaluer = BranchPythonOperator(
        task_id="evaluer_situation_epidemique",
        python_callable=evaluer_situation_epidemique,
        templates_dict={
            "semaine": "{{ execution_date.year }}-S{{ '%02d' % execution_date.isocalendar()[1] }}",
        },
        provide_context=True,
    )

    alerte_ars = PythonOperator(
        task_id="declencher_alerte_ars",
        python_callable=declencher_alerte_ars,
        provide_context=True,
    )
    bulletin = PythonOperator(
        task_id="envoyer_bulletin_surveillance",
        python_callable=envoyer_bulletin_surveillance,
        provide_context=True,
    )
    normale = PythonOperator(
        task_id="confirmer_situation_normale",
        python_callable=confirmer_situation_normale,
        provide_context=True,
    )

    # Étape 9 — Rapport final
    generer_rapport = PythonOperator(
        task_id="generer_rapport_hebdomadaire",
        python_callable=generer_rapport_hebdomadaire,
        templates_dict={
            "semaine": "{{ execution_date.year }}-S{{ '%02d' % execution_date.isocalendar()[1] }}",
        },
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        provide_context=True,
    )

    # Dépendances
    (
        init_base_donnees
        >> tg_collecte
        >> tg_persistance_brute
        >> tg_traitement
        >> tg_persistance_op
        >> evaluer
        >> [alerte_ars, bulletin, normale]
    )

    alerte_ars >> generer_rapport
    bulletin >> generer_rapport
    normale >> generer_rapport
