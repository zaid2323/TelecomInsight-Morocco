# TelecomInsight Morocco

Ce projet mesure l'évolution du marché marocain de l'Internet et estime le parc du trimestre suivant. Il permet de suivre la taille du marché, la dynamique des technologies et la position des opérateurs. Le pipeline combine Python, Spark SQL, Structured Streaming et Spark MLlib.

Le classeur fournit 83 trimestres du T1 2006 au T3 2026. La fiche ANRT indique la même période et une licence ODbL. La validation du sujet par les enseignants reste à confirmer. [Fiche officielle Parc de l'Internet](https://www.data.gov.ma/data/fr/dataset/parc-de-l-internet-2006-2022)

## Installation

Utiliser Python 3.12 et un JDK 17 ou 21. Exécuter les commandes depuis la racine du projet dans un terminal Linux. Sur Windows, lancer Ubuntu WSL puis se placer dans `/mnt/d/bigdata`. L'écriture Parquet de Spark sous Windows requiert les composants natifs Hadoop, absents de l'environnement Windows utilisé ici.

```bash
python3 -m venv .venv-linux
source .venv-linux/bin/activate
python -m pip install -r requirements.txt
python -m ipykernel install --sys-prefix
python -m pip check
```

Les chemins du projet sont résolus depuis les fichiers sources. Les commandes de module s'exécutent depuis la racine.

## Exécution

Le notebook exécute le pipeline dans l'ordre, y compris une simulation courte avec reprise du checkpoint. Il produit les graphiques, le profil de qualité et les résultats numériques.

```bash
jupyter execute --inplace --timeout=240 notebooks/TelecomInsight_Morocco.ipynb
```

Les commandes suivantes permettent aussi d'exécuter les composants individuellement.

```bash
python -m src.preprocessing
python -m src.analytics
python -m src.train_model
python -m src.producer --run soutenance --delay 0 --limit 2
python -m src.streaming --run soutenance
python -m src.producer --run soutenance --delay 0 --limit 1
python -m src.streaming --run soutenance
```

Pour une démonstration continue, lancer `python -m src.streaming --run soutenance --continu` dans un terminal et `python -m src.producer --run soutenance --delay 2` dans un second. Interrompre le consommateur avec Ctrl+C. Le notebook et le mode par défaut bornent l'exécution du consommateur. Utiliser une nouvelle valeur de `--run` pour recommencer depuis le T1 2006 avec un dossier et un checkpoint neufs.

## Dashboard

Après production des résultats, lancer l'application depuis le même environnement Spark, puis ouvrir [TelecomInsight Morocco en local](http://127.0.0.1:8501).

```bash
python -m streamlit run app.py
```

- **Vue globale du marché** — sélectionner une année ou une période pour consulter le parc, la pénétration, les croissances et la répartition par technologie.
- **Concurrence et technologies** — filtrer les opérateurs ou les technologies et comparer les rangs, les parts de marché et les séries de croissance.
- **Streaming et prévision** — choisir une simulation pour suivre les dépôts, ou ouvrir l'onglet Machine Learning pour lire la comparaison des modèles et la prévision.

Pour la démonstration du streaming, démarrer le consommateur en continu dans un terminal. Dans un second, utiliser `python -m src.producer --run soutenance --limit 1` pour déposer un trimestre à la fois. Le dashboard actualise les observations validées toutes les cinq secondes. Choisir le même nom de simulation dans l'interface.

```bash
python -m unittest discover -s tests -v
```

Les quatre tests d’intégration passent sous Ubuntu WSL. Ils couvrent les filtres, l’absence de résultats et la reproduction d’une prédiction après rechargement du modèle. Chrome a servi à vérifier le parcours sur les trois pages, l’affichage sur écran étroit et l’actualisation du flux après l’ajout du T2 2006.

## Livrables de l’étape 2

- [Rapport académique](reports/Rapport_TelecomInsight_Morocco.docx)
- [Présentation de soutenance et notes orales](reports/Soutenance_TelecomInsight_Morocco.pptx)
- [Scénario de démonstration](reports/Demonstration.md)
- [Notebook et instructions Databricks](databricks/README.md). Intégration préparée pour un volume Unity Catalog et une session Spark 4. L'exécution sur un espace Databricks reste à vérifier.

## Données et résultats

| Emplacement | Contenu |
|---|---|
| `parc_internet.xlsx` | Classeur source conservé tel quel |
| `src/` | Préparation, requêtes SQL, producteur, consommateur et modèle |
| `notebooks/TelecomInsight_Morocco.ipynb` | Démarche académique et contrôles exécutables |
| `data/raw/`, `data/prepared/`, `data/quarterly/` | CSV d'extraction, tables Parquet et fichiers trimestriels |
| `data/streaming/<run>/`, `checkpoints/<run>/` | Entrées, sortie Parquet, suivi JSON et reprise du flux |
| `results/dictionnaire.json`, `results/qualite.json` | Libellés, unités, couverture et qualité par série |
| `results/sql/`, `results/dernier_kpi.json` | Indicateurs par période, opérateur et technologie |
| `models/parc_internet/`, `results/ml/` | Modèle MLlib, configuration, métriques, prévisions et graphique |

Les NA sont conservés sous forme de valeurs nulles. Les valeurs en milliers sont converties en abonnements. L'unité de la FTTH est inférée de son ordre de grandeur et de son libellé source. Le taux de pénétration est exprimé en pourcentage et peut dépasser 100 %. L'année 2026 s'arrête au T3 et la vue annuelle précise le dernier trimestre observé. Le flux rejoue l'historique du classeur. Les prévisions à un trimestre utilisent les valeurs réellement disponibles avant chaque date prédite. L'évaluation porte sur une seule fenêtre chronologique et la prévision ne fournit pas d'intervalle d'incertitude.

## Bilan des traitements

- La feuille `Parc_Internet` occupe la plage Excel A1:AB103. Les 83 lignes du tableau comptent 19 colonnes utiles, dont 18 séries. Parmi les 1 494 cellules de mesure, 183 contiennent `NA`. Spark a vérifié l'unicité des périodes et l'absence de valeurs numériques négatives. La somme des trois opérateurs est comparable au parc officiel pour 74 trimestres. L'écart maximal est de 1 000 abonnements, cohérent avec la précision de certaines valeurs en milliers.
- Au T3 2026, le parc compte 44 306 000 abonnements, en hausse de 5,48 % sur un trimestre et de 2,07 % sur un an. La pénétration atteint 118,93 %. Le mobile représente 41 286 000 abonnements, l'ADSL 1 303 000 et la FTTH 1 645 726.
- La simulation courte a produit deux micro-batches Spark de 18 lignes chacun, persistés en Parquet. Les 36 observations avaient une clé distincte et étaient valides. Le dernier trimestre reçu était le T2 2006. Une reprise sans nouvel envoi a conservé les 36 lignes. Le détail figure dans `results/validation_streaming.json`.

La régression ridge a été entraînée sur 63 trimestres, du T1 2007 au T3 2022, puis évaluée sur 16 trimestres, du T4 2022 au T3 2026. Les quatre premiers trimestres servent à construire l'historique.

| Méthode | MAE (abonnements) | RMSE (abonnements) | R² |
|---|---:|---:|---:|
| Régression Spark MLlib | 1 253 079 | 1 492 289 | 0,645 |
| Dernier trimestre connu | 1 334 971 | 1 622 975 | 0,580 |

La régression réduit la MAE d'environ 6,1 % et la RMSE d'environ 8,1 % sur cette fenêtre. Elle estime le parc à 45,82 millions d'abonnements au T4 2026, soit une hausse de 3,42 % sur le dernier parc observé. La taille de la MAE reste importante au regard de la hausse estimée, d'environ 1,51 million d'abonnements.

## Environnement de validation

L'exécution locale a utilisé Ubuntu WSL, Python 3.14.4, Java 17 et Spark 4.0.1. Le téléchargement du paquet PySpark complet a expiré. L'environnement de validation utilise les modules Python Apache Spark et les JAR de la même version récupérés auprès de Maven Central. Sur cette machine, ces fichiers sont disponibles dans les dossiers ignorés par Git. Les commandes suivantes permettent de réutiliser l'environnement déjà préparé depuis Ubuntu WSL.

```bash
cd /mnt/d/bigdata
source .venv-wsl/bin/activate
export SPARK_HOME="$PWD/.venv/downloads/pyspark_client-4.0.1"
export PYTHONPATH="$SPARK_HOME"
jupyter execute --inplace --timeout=240 notebooks/TelecomInsight_Morocco.ipynb
```
