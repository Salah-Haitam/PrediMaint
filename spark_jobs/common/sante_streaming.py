"""
Healthcheck du conteneur spark-streaming (appelé par Docker toutes les 20 s).

Sain = l'interface du driver répond ET au moins un executor actif est attaché.
Un driver dont les executors ont disparu (ex. erreur mémoire) répond encore sur
le port 4040 mais ne traite plus rien : ce test le rend « unhealthy ».
"""
import json
import sys
import urllib.request

BASE = "http://localhost:4040/api/v1/applications"
try:
    app = json.load(urllib.request.urlopen(BASE, timeout=4))[0]["id"]
    executors = json.load(urllib.request.urlopen(f"{BASE}/{app}/executors", timeout=4))
    actifs = [e for e in executors if e["id"] != "driver" and e.get("isActive", True)]
    sys.exit(0 if actifs else 1)
except Exception:
    sys.exit(1)
