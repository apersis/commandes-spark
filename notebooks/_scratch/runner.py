import os, sys, time
os.environ.setdefault("MPLBACKEND", "Agg")
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

spark = (SparkSession.builder.appName("livraisons-test")
         .master("spark://spark-master:7077")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
DATA = "/work/data"
RESULTATS = "/work/resultats"

def haversine(lon1, lat1, lon2, lat2):
    lon1, lat1, lon2, lat2 = [F.col(c) if isinstance(c, str) else c for c in (lon1, lat1, lon2, lat2)]
    dlon = F.radians(lon2 - lon1); dlat = F.radians(lat2 - lat1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    return 2 * 6371.0 * F.asin(F.sqrt(a))

import plotly.graph_objects as go
go.Figure.show = lambda self, *a, **k: print("[plotly figure OK]")

src = open("/work/notebooks/_scratch/pipeline.py", encoding="utf-8").read()
blocs = []
courant, titre = [], "PREAMBULE"
for ligne in src.splitlines():
    if ligne.startswith("# === CELL "):
        if courant: blocs.append((titre, "\n".join(courant)))
        titre, courant = ligne.strip("# ="), []
    else:
        courant.append(ligne)
if courant: blocs.append((titre, "\n".join(courant)))

env = dict(globals())
for titre, code in blocs:
    print(f"\n{'='*70}\n### {titre}\n{'='*70}", flush=True)
    t0 = time.time()
    try:
        exec(compile(code, f"<{titre}>", "exec"), env)
    except Exception as e:
        import traceback; traceback.print_exc()
        print(f"!!! ECHEC {titre}", flush=True)
        sys.exit(1)
    print(f"[{titre} ok en {time.time()-t0:.1f}s]", flush=True)
print("\n*** PIPELINE COMPLET OK ***")
