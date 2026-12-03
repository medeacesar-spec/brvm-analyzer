"""Déclencheur de secours : Supabase lance les workflows GitHub à heure fixe.

Pourquoi
--------
Le planificateur de GitHub (« schedule » des workflows) saute des
déclenchements quand il est chargé. Mesure du 16/11 au 03/12/2026 :
2 à 3 réveils par jour au lieu de 12, puis 37 heures sans un seul lancement
(01/12 19:19 → 03/12 08:54 UTC), y compris pour la mise à jour des cours et
le snapshot du soir. L'app Streamlit s'endort après ~12 h sans visite.

Un lancement à la demande (« workflow_dispatch ») passe par un autre circuit
que le planificateur et n'est pas sauté. Ici, c'est la base Supabase qui
appelle l'API GitHub à heure fixe (extensions pg_cron + pg_net).

Prérequis (fait par l'utilisateur, jamais par un script)
--------------------------------------------------------
Un jeton GitHub « fine-grained » limité à ce dépôt, permission
Actions : Read and write, rangé dans le coffre de Supabase :

    select vault.create_secret('<jeton>', 'github_dispatch');

Usage
-----
    python scripts/declencheur_supabase.py            # simulation : affiche le SQL
    python scripts/declencheur_supabase.py --ecrire   # installe / met à jour
    python scripts/declencheur_supabase.py --etat     # derniers appels et réponses

Idempotent : cron.schedule remplace une tâche de même nom.
"""
from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

DEPOT = "medeacesar-spec/brvm-analyzer"
SECRET = "github_dispatch"

# nom de tâche -> (cron en UTC, fichier workflow)
TACHES = {
    # Toutes les 2 h, décalé de la minute 0 où tout le monde planifie.
    "gh_keepalive": ("23 */2 * * *", "keepalive.yml"),
    # Mêmes heures que les crons GitHub existants (jours ouvrés).
    "gh_intraday": ("0 9,11,13,15 * * 1-5", "intraday_refresh.yml"),
    "gh_snapshot": ("0 16 * * 1-5", "daily_snapshot.yml"),
}


def _commande_http(workflow: str) -> str:
    """Corps SQL exécuté par pg_cron : un POST workflow_dispatch."""
    url = f"https://api.github.com/repos/{DEPOT}/actions/workflows/{workflow}/dispatches"
    return f"""
select net.http_post(
  url := '{url}',
  headers := jsonb_build_object(
    'Authorization', 'Bearer ' || (select decrypted_secret from vault.decrypted_secrets where name = '{SECRET}'),
    'Accept', 'application/vnd.github+json',
    'User-Agent', 'brvm-analyzer-pgcron',
    'X-GitHub-Api-Version', '2022-11-28'
  ),
  body := '{{"ref":"main"}}'::jsonb
);""".strip()


def instructions_sql() -> list[str]:
    sql = [
        "create extension if not exists pg_cron",
        "create extension if not exists pg_net",
    ]
    for nom, (cron, wf) in TACHES.items():
        corps = _commande_http(wf).replace("$$", "")
        sql.append(f"select cron.schedule('{nom}', '{cron}', $cmd${corps}$cmd$)")
    return sql


def _secret_present(cur) -> bool:
    cur.execute("select count(*) as n from vault.secrets where name = %s", (SECRET,))
    row = cur.fetchone()
    return (row["n"] if isinstance(row, dict) else row[0]) > 0


def etat(cur) -> None:
    cur.execute(
        "select jobname, schedule, active from cron.job where jobname like 'gh_%%' order by jobname"
    )
    for r in cur.fetchall():
        print("tâche", dict(r) if isinstance(r, dict) else r)
    cur.execute(
        """select d.start_time, d.status, d.return_message, j.jobname
           from cron.job_run_details d join cron.job j using (jobid)
           where j.jobname like 'gh_%%' order by d.start_time desc limit 12"""
    )
    for r in cur.fetchall():
        print("exécution", dict(r) if isinstance(r, dict) else r)
    cur.execute(
        "select id, status_code, created, left(coalesce(content, error_msg, ''), 120) as detail "
        "from net._http_response order by created desc limit 12"
    )
    for r in cur.fetchall():
        print("réponse", dict(r) if isinstance(r, dict) else r)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--ecrire", action="store_true")
    p.add_argument("--etat", action="store_true")
    a = p.parse_args()

    sql = instructions_sql()
    if not (a.ecrire or a.etat):
        print("-- SIMULATION : rien n'est écrit\n")
        for s in sql:
            print(s + ";\n")
        return

    import psycopg
    from psycopg.rows import dict_row

    from data.db import _get_database_url

    with psycopg.connect(_get_database_url(), prepare_threshold=None, row_factory=dict_row) as conn:
        cur = conn.cursor()
        if a.etat:
            etat(cur)
            return
        if not _secret_present(cur):
            sys.exit(f"Secret '{SECRET}' absent du coffre Supabase : rien installé.")
        for s in sql:
            cur.execute(s)
        conn.commit()
        print("Installé :", ", ".join(TACHES))


if __name__ == "__main__":
    main()
