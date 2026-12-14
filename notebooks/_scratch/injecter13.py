# -*- coding: utf-8 -*-
"""Injecte dans le notebook le code des parties 1, 2 et 3 uniquement."""
import io, json, re

NB = "notebooks/exercice_livraisons.ipynb"
CIBLES = [6, 8, 11, 13, 15, 17, 20, 23, 25]   # parties 1, 2 et 3

src = io.open("notebooks/_scratch/pipeline.py", encoding="utf-8").read()
blocs, courant, titre = {}, [], None
for ligne in src.splitlines():
    m = re.match(r"# === CELL (\S+) ===", ligne)
    if m:
        if titre is not None:
            blocs[titre] = "\n".join(courant).strip("\n")
        titre, courant = m.group(1), []
    elif titre is not None:
        courant.append(ligne)
if titre is not None:
    blocs[titre] = "\n".join(courant).strip("\n")

nb = json.load(io.open(NB, encoding="utf-8"))
cells = nb["cells"]

def source(txt):
    lignes = txt.split("\n")
    return [l + "\n" for l in lignes[:-1]] + [lignes[-1]]

for i in CIBLES:
    c = cells[i]
    assert c["cell_type"] == "code", f"cellule {i} : pas une cellule de code"
    assert "".join(c["source"]).strip() == "", f"cellule {i} : deja remplie"
    c["source"] = source(blocs[str(i)])
    c["outputs"] = []
    c["execution_count"] = None

json.dump(nb, io.open(NB, "w", encoding="utf-8", newline="\n"), ensure_ascii=False, indent=1)
print(f"{len(CIBLES)} cellules remplies : {CIBLES}")
vides = [i for i, c in enumerate(cells)
         if c["cell_type"] == "code" and "".join(c["source"]).strip() == ""]
print(f"cellules de code encore vides ({len(vides)}) : {vides}")
