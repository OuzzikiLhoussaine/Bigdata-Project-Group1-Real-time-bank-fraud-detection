#!/usr/bin/env python3
"""Contrôle en lecture seule une configuration HDFS de test."""

import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

def arret(message):
    raise SystemExit("ARRÊT : " + message)

if len(sys.argv) != 2:
    arret("usage : python3 scripts/verifier_hdfs_test.py DOSSIER_TEST")

projet = Path(__file__).resolve().parent.parent
data = (projet / "data").resolve()
argument = Path(sys.argv[1])

if argument.is_symlink() or not argument.is_dir():
    arret("dossier de test absent ou lien symbolique.")

base = argument.resolve()
if base.parent != data or not re.fullmatch(r"test-hdfs-[a-z0-9_]+", base.name):
    arret("dossier hors du périmètre autorisé.")

conf = base / "conf"
for dossier in (conf, base / "pids", base / "journaux"):
    if dossier.is_symlink() or not dossier.is_dir():
        arret(f"dossier absent ou lien symbolique : {dossier}")

for nom in ("namenode", "datanode", "tmp"):
    chemin = base / nom
    if chemin.exists() or chemin.is_symlink():
        arret(f"chemin de stockage déjà présent : {chemin}")

attendus = {
    "core-site.xml": {
        "fs.defaultFS": "hdfs://127.0.0.1:19000",
        "hadoop.tmp.dir": str(base / "tmp"),
    },
    "hdfs-site.xml": {
        "dfs.replication": "1",
        "dfs.namenode.name.dir": str(base / "namenode"),
        "dfs.datanode.data.dir": str(base / "datanode"),
        "dfs.namenode.http-address": "127.0.0.1:19870",
        "dfs.datanode.address": "127.0.0.1:19866",
        "dfs.datanode.http.address": "127.0.0.1:19864",
        "dfs.datanode.ipc.address": "127.0.0.1:19867",
    },
}

if {p.name for p in conf.iterdir()} != {
    "core-site.xml", "hdfs-site.xml", "log4j.properties"
}:
    arret("contenu inattendu dans conf.")

for nom in ("core-site.xml", "hdfs-site.xml", "log4j.properties"):
    chemin = conf / nom
    if chemin.is_symlink() or not chemin.is_file():
        arret(f"fichier absent ou lien symbolique : {chemin}")

for nom, valeurs in attendus.items():
    try:
        racine = ET.parse(conf / nom).getroot()
    except ET.ParseError as exc:
        arret(f"XML invalide dans {nom} : {exc}")
    if racine.tag != "configuration":
        arret(f"racine XML inattendue dans {nom}.")
    proprietes = {}
    for prop in racine:
        if prop.tag != "property" or [e.tag for e in prop] != ["name", "value"]:
            arret(f"structure inattendue dans {nom}.")
        cle, valeur = (e.text for e in prop)
        if cle in proprietes:
            arret(f"propriété en double dans {nom} : {cle}")
        proprietes[cle] = valeur
    if proprietes != valeurs:
        arret(f"propriétés inattendues dans {nom}.")

print("Configuration de test conforme :", base)
print("Stockages absents ; aucun formatage ni démarrage effectué.")
