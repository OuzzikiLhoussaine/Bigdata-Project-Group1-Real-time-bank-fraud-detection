#!/usr/bin/env python3
"""Prépare une configuration HDFS de test, sans formater ni démarrer."""

import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

projet = Path(__file__).resolve().parent.parent
data = projet / "data"

if not data.is_dir():
    raise SystemExit("ARRÊT : dossier data introuvable.")

base = Path(tempfile.mkdtemp(prefix="test-hdfs-", dir=data))
conf = base / "conf"
conf.mkdir()
(base / "pids").mkdir()
(base / "journaux").mkdir()

def ecrire_xml(nom, valeurs):
    racine = ET.Element("configuration")
    for cle, valeur in valeurs.items():
        prop = ET.SubElement(racine, "property")
        ET.SubElement(prop, "name").text = cle
        ET.SubElement(prop, "value").text = str(valeur)
    ET.indent(racine)
    ET.ElementTree(racine).write(
        conf / nom, encoding="utf-8", xml_declaration=True
    )

ecrire_xml("core-site.xml", {
    "fs.defaultFS": "hdfs://127.0.0.1:19000",
    "hadoop.tmp.dir": base / "tmp",
})

ecrire_xml("hdfs-site.xml", {
    "dfs.replication": "1",
    "dfs.namenode.name.dir": base / "namenode",
    "dfs.datanode.data.dir": base / "datanode",
    "dfs.namenode.http-address": "127.0.0.1:19870",
    "dfs.datanode.address": "127.0.0.1:19866",
    "dfs.datanode.http.address": "127.0.0.1:19864",
    "dfs.datanode.ipc.address": "127.0.0.1:19867",
})

(conf / "log4j.properties").write_text(
    "log4j.rootLogger=INFO, console\n"
    "log4j.appender.console=org.apache.log4j.ConsoleAppender\n"
    "log4j.appender.console.target=System.err\n"
    "log4j.appender.console.layout=org.apache.log4j.PatternLayout\n"
    "log4j.appender.console.layout.ConversionPattern=%d %-5p %c: %m%n\n",
    encoding="utf-8",
)

print("Dossier de test :", base)
print("Configuration :", conf)
print("PID :", base / "pids")
print("Journaux :", base / "journaux")
print("Ports fixes : 19000, 19870, 19866, 19864, 19867")
print("Vérifier que les ports sont libres avant tout démarrage.")
print("Aucun formatage ni démarrage effectué.")
