#!/usr/bin/env python3
"""Ce qui attend un relevé, ce qui tarde, et ce qui ne se collecte plus.

Depuis le 03/10/2026 les chiffres de période (trimestres, semestres) ne
s'écrivent plus que par relevé au PDF, recoupé. Rien ne disait alors QUELS
rapports attendaient : l'alerte du tableau de bord ne montre que le trimestre
le plus récent attendu, et le 03/12/2026 elle annonçait « T3 2026 manquant »
pour quinze titres sans distinguer :

  - douze rapports PUBLIÉS sur brvm.org mais pas encore relevés ;
  - trois émetteurs réellement EN RETARD (rien de paru) ;
  - quatre semestres publiés en octobre, jamais relevés, que l'alerte
    masquait parce qu'un trimestre plus récent était attendu ;
  - un fil RichBourse muet depuis le 30/10 (0 publication par soir).

Ce script fait ces quatre constats, en lecture seule. La routine de quinzaine
le lance ; s'il y a quelque chose à faire, il écrit `a_relever.md`, dont le
workflow fait un billet.

Usage :
    python3 scripts/periodes_a_relever.py [--jours=180] [--sortie=a_relever.md]
"""
from __future__ import annotations

import argparse
import os
import re
import sys
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from data.db import get_connection  # noqa: E402

# Rang écrit dans le nom de fichier brvm.org. « 3e » seul compte : son absence
# a fait classer 37 rapports T3 2026 en annuels le 09/11/2026.
_RANG = (r"(1er|1ere|premier|2e|2eme|2nd|second|deuxieme|3e|3eme|troisieme|"
         r"4e|4eme|quatrieme)")
_MOTIF = re.compile(_RANG + r"[_\- ]*(trimestre|semestre)[_\- ]*(?:de[_\- ]*l[_\- ]*annee[_\- ]*)?(\d{4})?")
_RANGS = {"1er": 1, "1ere": 1, "premier": 1, "2e": 2, "2eme": 2, "2nd": 2,
          "second": 2, "deuxieme": 2, "3e": 3, "3eme": 3, "troisieme": 3,
          "4e": 4, "4eme": 4, "quatrieme": 4}

# Trimestre CALENDAIRE de l'arrêté : un S1 et un « 2e trimestre » arrêtent
# tous deux au 30 juin. Même table que get_data_gaps (data/storage.py).
_CAL = {"T1": 1, "S1": 2, "T2": 2, "T3": 3, "T4": 4, "S2": 4}
_LIBELLE = {1: "T1", 2: "S1/T2", 3: "T3", 4: "T4/S2"}

# Délai légal UEMOA après l'arrêté, en jours, avant de dire « en retard ».
# T1/T3 : 45 jours. Semestre : quatre mois (fin octobre). T4 : géré par
# l'exercice annuel, pas ici.
_DELAI = {1: 45, 2: 123, 3: 45}
_ARRETE = {1: (3, 31), 2: (6, 30), 3: (9, 30)}


def _sans_accents(s: str) -> str:
    return (s.lower().replace("è", "e").replace("é", "e").replace("ê", "e")
            .replace("’", "").replace("'", ""))


def periode_du_nom(url: str, annee_defaut=None):
    """(exercice, trimestre calendaire, libellé) de la période la plus récente
    citée dans le nom du fichier, ou None.

    Un même fichier peut en citer deux (« 4e trimestre 2025 et 1er trimestre
    2026 ») : on retient la plus récente, celle qu'il apporte de neuf.
    """
    nom = _sans_accents(url.rsplit("/", 1)[-1])
    vues = []
    for m in _MOTIF.finditer(nom):
        rang = _RANGS[m.group(1)]
        nature = "S" if m.group(2) == "semestre" else "T"
        libelle = f"{nature}{rang}"
        annee = int(m.group(3)) if m.group(3) else annee_defaut
        if annee and libelle in _CAL:
            vues.append((int(annee), _CAL[libelle], libelle))
    return max(vues) if vues else None


def _date_du_nom(url: str):
    m = re.match(r"(\d{8})", url.rsplit("/", 1)[-1])
    if not m:
        return None
    try:
        return datetime.strptime(m.group(1), "%Y%m%d").date()
    except ValueError:
        return None


def _rows(cnx, sql, params=()):
    return [dict(r) for r in cnx.execute(sql, params)]


def constater(jours: int = 180, aujourdhui: date | None = None) -> dict:
    aujourdhui = aujourdhui or date.today()
    cnx = get_connection()
    cotes = {r["ticker"]: r["company_name"] for r in _rows(
        cnx, "SELECT ticker, company_name FROM market_data WHERE price > 0")}
    en_base = {(r["ticker"], int(r["fiscal_year"]), _CAL.get((r["periode"] or "").upper(), r["quarter"]))
               for r in _rows(cnx, "SELECT ticker, fiscal_year, periode, quarter FROM quarterly_data "
                                   "WHERE revenue IS NOT NULL OR net_income IS NOT NULL")}
    ignores = {r["ticker"] for r in _rows(
        cnx, "SELECT ticker FROM ignored_gaps WHERE gap_type = 'trimestriel'")}
    liens = _rows(cnx, "SELECT ticker, fiscal_year, url, created_at FROM report_links "
                       "WHERE url IS NOT NULL")
    fil = _rows(cnx, "SELECT MAX(pub_date) AS derniere FROM publications")
    scan = _rows(cnx, "SELECT MAX(created_at) AS dernier FROM report_links")
    cnx.close()

    # Toutes les périodes que brvm.org a publiées, par titre.
    publiees = {}          # (ticker, exercice, trim) -> (date, nom de fichier)
    for l in liens:
        tk = l["ticker"]
        if tk not in cotes:
            continue
        p = periode_du_nom(l["url"], l.get("fiscal_year"))
        if not p:
            continue
        annee, trim, _ = p
        quand = _date_du_nom(l["url"]) or (l["created_at"].date()
                                           if hasattr(l["created_at"], "date") else None)
        cle = (tk, annee, trim)
        if cle not in publiees or (quand and publiees[cle][0] and quand < publiees[cle][0]):
            publiees[cle] = (quand, l["url"].rsplit("/", 1)[-1])

    # 1. Publiées, pas relevées (fenêtre récente : l'historique a été repris
    #    par campagnes, et certaines absences y sont voulues — BIIC en PCB).
    limite = aujourdhui - timedelta(days=jours)
    a_relever = sorted(
        (q[0] or limite, tk, annee, trim, q[1])
        for (tk, annee, trim), q in publiees.items()
        if (tk, annee, trim) not in en_base and tk not in ignores
        # L'exercice compte autant que la date : l'historique importe en
        # septembre 2026 (rapports 2017-2022, noms sans date) portait une date
        # d'entree recente et passait pour « a relever ».
        and annee >= aujourdhui.year - 1
        and (q[0] is None or q[0] >= limite) and trim in (1, 2, 3))

    # 2. En retard : le délai légal est passé, l'émetteur publiait cette
    #    période l'an dernier, et rien n'est paru cette année.
    retards = []
    for trim, (mois, jour) in _ARRETE.items():
        for annee in (aujourdhui.year, aujourdhui.year - 1):
            echeance = date(annee, mois, jour) + timedelta(days=_DELAI[trim])
            if echeance > aujourdhui or (aujourdhui - echeance).days > 200:
                continue
            for tk in cotes:
                if tk in ignores:
                    continue
                publiait = ((tk, annee - 1, trim) in publiees
                            or (tk, annee - 1, trim) in en_base)
                paru = (tk, annee, trim) in publiees or (tk, annee, trim) in en_base
                if publiait and not paru:
                    retards.append((tk, annee, trim, echeance))

    # 3. Collecte : un fil muet ne se voit pas, il faut le dater.
    derniere_pub = fil[0]["derniere"] if fil else None
    if isinstance(derniere_pub, str):
        derniere_pub = datetime.strptime(derniere_pub[:10], "%Y-%m-%d").date()
    dernier_scan = scan[0]["dernier"] if scan else None
    if hasattr(dernier_scan, "date"):
        dernier_scan = dernier_scan.date()

    return {"cotes": cotes, "a_relever": a_relever, "retards": sorted(retards),
            "derniere_pub": derniere_pub, "dernier_scan": dernier_scan,
            "aujourdhui": aujourdhui}


def rediger(c: dict) -> tuple[str, bool]:
    """Texte du constat, et s'il y a quelque chose à faire."""
    j = c["aujourdhui"]
    lignes = [f"# Rapports de période — constat du {j:%d/%m/%Y}", ""]
    a_faire = False

    lignes.append(f"## Publiés sur brvm.org, pas encore relevés ({len(c['a_relever'])})")
    if c["a_relever"]:
        a_faire = True
        lignes += ["", "| Titre | Société | Période | Publié le | Attend depuis | Fichier |",
                   "|---|---|---|---|---|---|"]
        for quand, tk, annee, trim, nom in c["a_relever"]:
            lignes.append(f"| {tk} | {c['cotes'].get(tk, '')} | {_LIBELLE[trim]} {annee} | "
                          f"{quand:%d/%m/%Y} | {(j - quand).days} j | `{nom[:70]}` |")
    else:
        lignes.append("\nRien.")

    lignes += ["", f"## Émetteurs en retard sur le délai légal ({len(c['retards'])})"]
    if c["retards"]:
        a_faire = True
        lignes += ["", "| Titre | Société | Période attendue | Échéance légale | Retard |",
                   "|---|---|---|---|---|"]
        for tk, annee, trim, ech in c["retards"]:
            lignes.append(f"| {tk} | {c['cotes'].get(tk, '')} | {_LIBELLE[trim]} {annee} | "
                          f"{ech:%d/%m/%Y} | {(j - ech).days} j |")
    else:
        lignes.append("\nAucun.")

    lignes += ["", "## Collecte"]
    for nom, d, seuil in (("Fil des publications (RichBourse/sikafinance)", c["derniere_pub"], 10),
                          ("Liste des rapports brvm.org", c["dernier_scan"], 30)):
        if d is None:
            lignes.append(f"- ⚠ {nom} : jamais alimenté")
            a_faire = True
        else:
            age = (j - d).days
            alerte = age > seuil
            a_faire |= alerte
            lignes.append(f"- {'⚠ ' if alerte else ''}{nom} : dernière entrée le "
                          f"{d:%d/%m/%Y} ({age} j{' — collecte probablement cassée' if alerte else ''})")
    return "\n".join(lignes) + "\n", a_faire


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--jours", type=int, default=180,
                    help="ancienneté maximale d'un rapport « à relever »")
    ap.add_argument("--sortie", default="a_relever.md")
    a = ap.parse_args()
    texte, a_faire = rediger(constater(a.jours))
    print(texte)
    if a_faire:
        with open(a.sortie, "w", encoding="utf-8") as f:
            f.write(texte)
        print(f"→ {a.sortie} écrit : un billet sera ouvert.")
    elif os.path.exists(a.sortie):
        os.remove(a.sortie)
    return 0


if __name__ == "__main__":
    sys.exit(main())
