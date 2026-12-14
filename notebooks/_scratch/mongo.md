Le notebook recalcule sans cesse les mêmes jointures : `journal` → `lignes` → `produits` pour obtenir un montant, `gps` → `livraisons` → `journal` pour rattacher un événement à une période à pied. Le principe retenu est donc d'**embarquer ce qui est toujours lu ensemble** et de **dupliquer les quelques champs qui évitent une jointure** (le nom du produit, la commune du client, l'entrepôt du véhicule). On écrit une fois, on lit souvent : c'est le bon compromis ici, puisque la donnée est un historique figé.

Six collections.

---

**1. `commandes`** — un document = une commande, avec ses lignes et son suivi.

```js
{ _id: "C0000001", client_id: "CL05658", horodatage: ISODate("2025-01-01T00:03:44Z"),
  montant: 184.20, poids_kg: 23.4, nb_lignes: 19,
  lignes: [ { produit_id: "P0037", nom: "Café moulu 250 g", categorie: "Épicerie",
              sous_categorie: "Boissons chaudes", quantite: 5, prix: 3.40, montant: 17.00 }, ... ],
  suivi: { nb_tentatives: 2, nb_echecs: 1, issue: "livree",
           signature: ISODate("2025-01-02T08:37:45Z"), delai_jours: 1,
           livreur_id: "L007", motifs_echec: ["absent"] } }
```

`lignes` est le tableau imbriqué central : il porte déjà `nom`, `categorie` et `sous_categorie`, donc **7.1 à 7.7** deviennent un seul `$unwind` + `$group` sans jamais toucher au catalogue. Le sous-document `suivi` est le résultat de **8.3** stocké une fois pour toutes : **8.1** (délai) et **8.2** (part du lendemain) se lisent directement sur `suivi.delai_jours`, **8.4** sur `suivi.motifs_echec`.

Index : `{client_id: 1, horodatage: 1}`, `{"suivi.issue": 1}`, `{"lignes.produit_id": 1}`.

---

**2. `livraisons`** — un document = une période à pied, soit un triplet (`livreur_id`, `jour`, `numero_livraison`).

```js
{ _id: { livreur_id: "L001", jour: ISODate("2025-01-06"), numero: 7 },
  vehicule_id: "V18", entrepot: "E2",
  debut: ISODate(...), fin: ISODate(...), duree_min: 6,
  position: { type: "Point", coordinates: [2.3412, 48.8721] },
  type: "livraison", distance_suivante_km: 1.84,
  evenements: [ { signature: ISODate(...), evenement: "livree", commande_id: "C0000008",
                  client_id: "CL00560", duree_ev_min: 3.2 }, ... ] }
```

C'est la collection qui fait disparaître le plus de travail. Le rattachement événement ↔ livraison de **5.4** — une jointure par intervalle, l'opération la plus coûteuse du notebook — est figé dans le tableau `evenements`. Dès lors : **5.6** se lit sur `type`, **5.7** sur `$size: "$evenements"`, **5.8** sur `evenements.duree_ev_min`, **5.9** sur un `$group` par `livreur_id`, **6.5** sur `distance_suivante_km`. Les orphelins de **5.5** n'existent plus comme calcul : ce sont les commandes dont `suivi.signature` n'apparaît dans aucun tableau, à vérifier une fois à l'écriture.

`position` est en GeoJSON pour un index `2dsphere` : la règle des 300 m de **5.6** et la commune la plus proche de **9.4** deviennent des `$near`/`$geoNear` au lieu d'un produit cartésien.

Index : `{livreur_id: 1, jour: 1}`, `{type: 1}`, `{position: "2dsphere"}`, `{"evenements.client_id": 1}`.

---

**3. `clients`** — un document = un client, le profil complet de la partie 9.

```js
{ _id: "CL05658", nb_commandes: 34, ca: 6180.40, panier_moyen: 181.78,
  premiere_commande: ISODate("2025-01-01"), derniere_commande: ISODate("2025-12-19"),
  position: { type: "Point", coordinates: [2.3412, 48.8721] },
  commune: "Paris 11e Arrondissement", code_postal: "75011",
  tentatives: 38, echecs: 3, taux_echec: 0.0789,
  categorie_dominante: "Épicerie", part_dominante: 0.41,
  unites_par_ligne: 2.14, segment: "3. 5 000 à 20 000" }
```

Table de faits agrégée, une ligne par client : **9.1 à 9.12** sont des `find` ou des `$group` sur un seul document par client, sans jointure. **9.5** (top 10 des communes) devient un `$group` sur `commune`, **9.9** sur `segment`, **9.11** sur `categorie_dominante`, **9.12** un `sort` sur `unites_par_ligne`.

Index : `{ca: -1}`, `{commune: 1}`, `{segment: 1}`, `{categorie_dominante: 1}`, `{position: "2dsphere"}`.

---

**4. `journees_vehicule`** — un document = un véhicule un jour donné.

```js
{ _id: { vehicule_id: "V18", jour: ISODate("2025-01-06") },
  livreur_id: "L001", entrepot: "E2",
  km: 87.3, debut_service: ISODate(...), fin_service: ISODate(...),
  nb_livraisons: 24, nb_signees: 22, nb_echecs: 2, charge_initiale_kg: 2581.6 }
```

10 392 documents au lieu de 5,17 M de points GPS. **6.2** (km par véhicule), **6.3** (km par livreur) et **6.4** (moyenne par véhicule-jour et par entrepôt) sont trois `$group` sur cette seule collection, puisque `entrepot` y est déjà dénormalisé — la table `vehicule_entrepot` de **4.2** disparaît en tant que telle.

Index : `{vehicule_id: 1, jour: 1}`, `{entrepot: 1}`, `{livreur_id: 1}`.

---

**5. `produits`** et **6. `entrepots`** — deux petites collections de référence (233 et 3 documents), copiées telles quelles. Elles ne servent qu'au moment d'écrire les quatre collections ci-dessus ; les lectures d'analyse n'y touchent plus, puisque leurs champs utiles sont déjà recopiés dans `commandes.lignes` et `journees_vehicule.entrepot`.

---

**Ce qu'on ne stocke pas.** Les 5,17 M de points GPS bruts n'ont pas leur place dans MongoDB : ils ne servent qu'à fabriquer `livraisons` et `journees_vehicule`. Ils restent en Parquet (question 11.1), relus par Spark le jour où la définition d'une livraison change. Seule la heatmap de vitesse **10.3** en dépend encore ; si on y tient, une collection `vitesses` pré-agrégée (mois × heure, 288 documents) suffit.

**Le prix à payer.** Cette dénormalisation suppose un historique figé. Un changement de prix au catalogue n'altère pas les commandes déjà écrites — ce qui est le comportement voulu, le montant d'une commande passée ne doit pas bouger — mais corriger le nom d'un produit obligerait à réécrire les documents concernés. C'est précisément l'arbitrage que fait un entrepôt d'analyse : on accepte la redondance en écriture pour supprimer les jointures en lecture.
