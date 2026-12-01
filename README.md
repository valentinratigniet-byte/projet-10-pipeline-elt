# Projet 10 — Pipeline ELT automatisé PostgreSQL → Power BI

[![CI](https://github.com/valentinratigniet-byte/projet-10-pipeline-elt/actions/workflows/ci.yml/badge.svg)](https://github.com/valentinratigniet-byte/projet-10-pipeline-elt/actions/workflows/ci.yml)

> **Un dashboard n'a de valeur que si ses données sont fraîches, sans intervention
> manuelle.** Ce pipeline ingère une source qui évolue, la transforme en modèle en
> étoile avec **dbt**, en **chargement incrémental**, orchestré par **Prefect** et
> testé automatiquement — la version industrialisée de la chaîne construite à la main
> aux [Projets 07→09](https://github.com/valentinratigniet-byte).

## 🧱 Architecture (ELT medallion)

🗺️ **[Schéma du dépôt (GitDiagram)](https://gitdiagram.com/valentinratigniet-byte/projet-10-pipeline-elt)** : vue d'ensemble générée automatiquement à partir du code.

```mermaid
flowchart LR
    SRC[("public (OLTP)<br/>source qui évolue")] -- "EL incrémental<br/>watermark" --> RAW[("raw<br/>copie brute")]
    RAW -- "dbt" --> STG["staging<br/>vues stg_*"]
    STG -- "dbt" --> MARTS["marts<br/>étoile fct_/dim_*"]
    MARTS --> BI["Power BI<br/>Projet 09"]
    PREFECT["Prefect<br/>orchestration, retries"] -.-> RAW
    PREFECT -.-> STG
    PREFECT -.-> MARTS

    style MARTS fill:#137A8B,color:#fff
    style SRC fill:#E4A93C,color:#1a1a1a
```

Détail et diagramme complémentaire : **[docs/pipeline.md](docs/pipeline.md)**.

| Couche | Rôle | Écrit par |
|---|---|---|
| `raw` | copie brute (jamais transformée) | `elt/extract_load.py` |
| `staging` | nettoyage/renommage, 1 vue par source | dbt (`stg_*`) |
| `marts` | modèle en étoile consommé par Power BI | dbt (`fct_sales`, `dim_*`) |

## ✨ Ce que le projet démontre

- **Pattern ELT** : on charge le brut, puis on transforme **dans** l'entrepôt (SQL/dbt).
- **Chargement incrémental** : watermark côté EL + modèle dbt incrémental → pas de
  doublon, pas de recalcul complet.
- **Tests de données** (dbt) : unicité des clés, `not_null`, intégrité référentielle.
- **Orchestration** (Prefect) : retries, logs, échec propre → alertable.

## 🧭 Méthodologie : la démarche, étape par étape

**1. Partir d'un besoin précis : un tableau de bord à jour sans intervention.** Aux Projets 07 → 09, la chaîne
était lancée à la main. La question devient : que faut-il pour que de nouvelles ventes arrivent seules dans
Power BI, sans doublon et sans tout recalculer ?

**2. Séparer le chargement de la transformation (ELT).** On copie d'abord la source telle quelle dans `raw`,
sans rien modifier, puis on transforme dans l'entrepôt avec dbt. Si une règle de calcul change, on rejoue dbt
sur le brut, sans réinterroger la source.

**3. Choisir la stratégie de chargement table par table.** Les dimensions (clients, catégories, produits) sont
petites : rechargées en entier, c'est plus simple et toujours juste. Les faits (commandes, lignes) grossissent :
on ne charge que les commandes dont l'identifiant dépasse le plus grand déjà présent (watermark). Le tout se fait
dans une seule transaction : en cas d'erreur, `raw` reste dans son état précédent.

**4. Rendre l'incrément sûr à rejouer.** Côté chargement, `ON CONFLICT DO NOTHING` sur la clé de ligne. Côté dbt,
`fct_sales` est incrémental avec une clé unique (commande, produit) et la stratégie `delete+insert` : relancer
deux fois le pipeline ne crée aucun doublon.

**5. Tester à chaque exécution, pas une fois.** 28 tests dbt (clés uniques, non nulles, intégrité référentielle,
statuts autorisés) tournent après chaque `dbt run`, dans le même flux. Un test rouge fait échouer le flux.

**6. Orchestrer pour les pannes.** Prefect enchaîne chargement → `dbt run` → `dbt test`, avec des relances
automatiques (2 pour le chargement, 1 pour dbt) et des logs par étape : une coupure réseau passagère ne demande
aucune intervention, un vrai problème s'arrête proprement.

**7. Prouver l'incrément par un chiffre.** Après l'ajout de 100 ventes simulées, `dbt run` insère 314 lignes et
la table passe de 121 017 à 121 331 lignes : seul le nouveau a été traité.

**Ce que j'ai écarté et pourquoi :** un rechargement complet à chaque exécution (simple, mais de plus en plus
lent), un incrément sur les dimensions (gain nul à ce volume). **Limite connue :** le watermark sur l'identifiant
ne voit pas une commande ancienne qui change de statut (une annulation tardive) ; il faudrait une date de
modification dans la source, ou une capture des changements (CDC), mise en œuvre au Projet 19 sur les fournisseurs SQL Server.

## 🚀 Rejouer le pipeline

Prérequis : la base du **Projet 07** lancée (Docker, port 5433) + **Python ≥ 3.11**
(environnement virtuel recommandé).

```bash
python -m venv .venv && .venv/Scripts/activate    # Windows (Linux/macOS : source .venv/bin/activate)
pip install -r requirements.txt

# 1. (optionnel) simuler des ventes fraîches dans la source
python elt/generate_new_orders.py 300

# 2. lancer tout le pipeline orchestré : EL -> dbt run -> dbt test
python elt/flow.py
```

Ou étape par étape :

```bash
python elt/extract_load.py                       # public -> raw (incrémental)
cd dbt_ecommerce
set DBT_PROFILES_DIR=%CD%                         # Windows (bash : export DBT_PROFILES_DIR=$PWD)
python -m dbt.cli.main run                        # raw -> staging -> marts
python -m dbt.cli.main test                       # tests de qualité
```

**Voir l'incrément fonctionner** : relancer l'étape 1 puis l'étape 2 → seules les
nouvelles commandes traversent le pipeline (le log affiche `+N commandes`).

## ✅ Validation (pipeline exécuté en vrai)

Flow Prefect complet exécuté de bout en bout (`python elt/flow.py`) :

```
✅ extract_load  → EL OK (watermark, charge uniquement le nouveau)
✅ dbt run       → 4 vues staging + 3 dimensions + fct_sales · PASS=8
✅ dbt test      → 28 tests de qualité · PASS=28  ERROR=0
   Flow 'elt-ecommerce' — Completed
```

- **Modèle en étoile** : `fct_sales` 121 017 lignes, `dim_customer` 5 000,
  `dim_product` 2 000, `dim_date` 733 — construits par dbt.
- **Tests dbt** (28) : unicité des clés, `not_null`, intégrité référentielle, valeurs autorisées (statut) → tous verts.
- **Incrémental via dbt** : après +100 ventes, `dbt run` affiche
  `incremental model marts.fct_sales … INSERT 0 314` et la table passe de
  121 017 à **121 331** (= +314) — dbt **ajoute** seulement le nouveau, sans rebuild.

> Testé avec dbt-core 1.12 (dbt-postgres) sur Python 3.12 dans un venv.

## 🔌 Brancher Power BI

Le rapport (Projet 09) pointe sur le schéma **`marts`** au lieu des CSV :
connecteur PostgreSQL → `localhost:5433`, base `ecommerce`, tables
`marts.fct_sales`, `marts.dim_customer`, `marts.dim_product`, `marts.dim_date`.
Un rafraîchissement Power BI relit les marts fraîchement reconstruits.

## 🗂️ Structure

```
projet-10-pipeline-elt/
├── README.md
├── requirements.txt
├── elt/
│   ├── generate_new_orders.py   ← simule une source qui évolue
│   ├── extract_load.py          ← EL incrémental (public -> raw, watermark)
│   └── flow.py                  ← orchestration Prefect (EL -> dbt run -> dbt test)
├── dbt_ecommerce/               ← projet dbt (transformations + tests)
│   ├── dbt_project.yml · profiles.yml
│   ├── macros/generate_schema_name.sql
│   └── models/
│       ├── staging/  (stg_* + sources + tests)
│       └── marts/    (fct_sales incrémental, dim_*, tests)
└── docs/pipeline.md             ← schéma & explication du pipeline
```

---

*Projet 10 du [Portfolio Data](https://github.com/valentinratigniet-byte). Industrialise la chaîne 07→09. Brique suivante :
Projet 11 — gouvernance & qualité (dictionnaire + lignage de l'entrepôt).*
