# -*- coding: utf-8 -*-
"""Injecte le code de pipeline.py dans les cellules vides du notebook."""
import io, json, re, sys

NB = "notebooks/exercice_livraisons.ipynb"
SRC = "notebooks/_scratch/pipeline.py"

src = io.open(SRC, encoding="utf-8").read()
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

poses = 0
for cle, code in blocs.items():
    if not cle.isdigit():
        continue
    i = int(cle)
    c = cells[i]
    assert c["cell_type"] == "code", f"cellule {i} n'est pas du code"
    if "".join(c["source"]).strip():
        continue                      # deja remplie (parties 1 a 3)
    c["source"] = source(code)
    c["outputs"] = []
    c["execution_count"] = None
    poses += 1

# --- 11.1 : la section 11 s'ouvre sur "Sauvegarde" mais la question manque dans le sujet.
md_111 = ("11.1) **Sauvegarde.** Écrivez les tables construites au fil du notebook "
          "dans `/work/resultats` au format Parquet, pour pouvoir les relire sans tout recalculer.")
idx_112 = next(i for i, c in enumerate(cells)
               if c["cell_type"] == "markdown" and "".join(c["source"]).startswith("11.2)"))
if not any("11.1)" in "".join(c["source"]) for c in cells):
    cells.insert(idx_112, {"cell_type": "markdown", "metadata": {}, "source": source(md_111)})
    cells.insert(idx_112 + 1, {"cell_type": "code", "metadata": {}, "execution_count": None,
                               "outputs": [], "source": source(blocs["11.1"])})
    poses += 1

# --- 11.2 : la proposition de modelisation, dans la cellule markdown finale
proposition = io.open("notebooks/_scratch/mongo.md", encoding="utf-8").read().strip()
dernier = cells[-1]
assert dernier["cell_type"] == "markdown" and "Votre proposition" in "".join(dernier["source"])
dernier["source"] = source("*Votre proposition :*\n\n" + proposition)
poses += 1

json.dump(nb, io.open(NB, "w", encoding="utf-8", newline="\n"), ensure_ascii=False, indent=1)
print(f"{poses} cellules remplies, {len(cells)} cellules au total")
vides = [i for i, c in enumerate(cells)
         if c["cell_type"] == "code" and "".join(c["source"]).strip() == ""]
print("cellules de code encore vides :", vides)
