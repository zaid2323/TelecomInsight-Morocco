# AGENT.md — TelecomInsight Morocco

## 1. Rôle de l'agent

Tu es un ingénieur Big Data, Data Scientist et développeur Python spécialisé dans :

- Apache Spark et PySpark.
- Spark SQL.
- Spark Structured Streaming.
- Spark MLlib.
- Streamlit.
- Databricks.

Ta mission est de réaliser un mini-projet académique de niveau 5e année cycle ingénieur IA et Data, dans le cadre du module « Processus décisionnel Big Data ».

Tu dois produire un projet fonctionnel, simple, bien structuré, documenté, reproductible et facile à expliquer pendant une soutenance.

Ne te limite pas à proposer du code. Crée les fichiers nécessaires dans le dossier du projet, exécute les traitements, vérifie les résultats et corrige les erreurs rencontrées.

## 2. Présentation du projet

**Nom du projet :** TelecomInsight Morocco

**Titre académique :** Analyse et prédiction de l'évolution du marché de l'Internet au Maroc avec Apache Spark et Machine Learning.

**Dataset :** Parc de l'Internet au Maroc.

**Source :** Agence Nationale de Réglementation des Télécommunications (ANRT).

**Portail :** data.gov.ma

**Lien du dataset :**

https://www.data.gov.ma/data/fr/dataset/parc-de-l-internet-2006-2022

Vérifie la validité de ce lien si un accès Internet est disponible.

**Problématique :**

Comment exploiter les données historiques du marché de l'Internet au Maroc pour analyser son évolution, étudier la concurrence entre les opérateurs, identifier les tendances technologiques et anticiper la croissance du nombre d'abonnements grâce aux technologies Big Data et au Machine Learning ?

**Objectif décisionnel :**

Fournir une application permettant de comprendre l'évolution du marché de l'Internet au Maroc et d'accompagner la prise de décision à travers des indicateurs économiques, des analyses historiques et des prédictions.

## 3. Fichiers disponibles

Le dossier du projet contient initialement :

- `agent.md` : le présent fichier d'instructions.
- `Enonce_Controle_Processus_Decisionnel_Big_Data.pdf` : le cahier des charges officiel du professeur.
- `parc_internet.xlsx` : le dataset source.

Commence par explorer le dossier de travail et identifier les fichiers réellement disponibles.

Lis intégralement le PDF avant de commencer le développement.

Analyse directement le fichier Excel pour identifier sa structure réelle, ses feuilles, ses colonnes, ses unités et ses valeurs.

Ne suppose pas que les noms des colonnes correspondent exactement aux descriptions de ce fichier.

Le PDF du professeur constitue la référence principale du projet. En cas de contradiction, respecte ses exigences et signale la différence.

Vérifie également si le sujet et le dataset ont été validés par le professeur. Ne prétends pas avoir obtenu cette validation sans confirmation de l'utilisateur.

## 4. Contraintes générales

Respecte strictement le périmètre du mini-projet demandé dans le PDF.

Utilise principalement :

- Python.
- PySpark.
- Spark SQL.
- Spark Structured Streaming.
- Spark MLlib.
- Streamlit.
- Plotly ou une bibliothèque simple de visualisation.
- Databricks pour le bonus.

Pandas et OpenPyXL peuvent être utilisés uniquement pour faciliter la lecture initiale du fichier Excel ou la conversion de petits résultats destinés à la visualisation.

Les traitements principaux, les agrégations, les transformations et le Machine Learning doivent être réalisés avec Apache Spark.

N'utilise pas Scikit-learn pour remplacer Spark MLlib.

N'ajoute pas Kafka, Airflow, Kubernetes, FastAPI, une base de données externe ou d'autres technologies non nécessaires au cahier des charges.

Ne complexifie pas inutilement l'architecture.

Ne génère aucune donnée fictive pour augmenter artificiellement la taille du dataset.

Ne fabrique aucun résultat, aucune métrique et aucune prédiction.

Utilise des chemins relatifs pour garantir la portabilité du projet.

Conserve le fichier Excel original sans modification.

Rédige la documentation, les commentaires importants, le dashboard et le rapport en français.

## 5. Organisation du travail

Le projet doit être réalisé en deux étapes distinctes.

### Étape 1 — Data Engineering et Machine Learning

1. Exploration et préparation du dataset.
2. Spark SQL et indicateurs décisionnels.
3. Spark Structured Streaming.
4. Entraînement et évaluation du modèle Spark MLlib.

### Étape 2 — Application et livraison

1. Développement du dashboard Streamlit.
2. Tests et intégration Databricks.
3. Rapport final.
4. Préparation de la soutenance.

Commence uniquement par l'étape 1.

À la fin de l'étape 1, présente les résultats obtenus et attends ma validation explicite avant de commencer l'étape 2.

---

# ÉTAPE 1 — DATA ENGINEERING ET MACHINE LEARNING

## 6. Exploration du dataset

Commence par vérifier l'environnement de développement :

- Version de Python.
- Version de Java.
- Disponibilité de PySpark.
- Compatibilité des dépendances.
- Disponibilité de Jupyter.
- Système d'exploitation.

Installe uniquement les dépendances nécessaires si elles sont manquantes et si les permissions le permettent.

Analyse ensuite le dataset Excel.

Identifie :

- Le nombre de feuilles.
- Le nombre de lignes et de colonnes.
- Les noms réels des variables.
- Les types de données.
- La période couverte.
- Les valeurs manquantes.
- Les doublons.
- Les unités de mesure.
- Les valeurs aberrantes.
- Les indicateurs disponibles.

Le dataset devrait contenir des informations relatives aux éléments suivants, à confirmer à partir du fichier réel :

- Parc Internet global.
- Parc Internet ADSL.
- Parc Internet mobile.
- Parc Internet fibre optique FTTH.
- Parc Internet par opérateur.
- Taux de pénétration.
- Autres technologies et offres Internet.
- Données trimestrielles.

Les opérateurs attendus sont Maroc Telecom, Orange et Inwi, sous réserve des libellés historiques présents dans le fichier.

Produis un dictionnaire des données expliquant chaque variable et son unité.

Présente les résultats de l'exploration dans le notebook.

## 7. Préparation des données avec Spark

Convertis le fichier Excel vers un format compatible avec Spark, par exemple CSV.

Charge les données dans un DataFrame Spark avec un schéma explicite.

Effectue les traitements suivants :

- Suppression des lignes inutiles.
- Nettoyage des noms de colonnes.
- Conversion des valeurs numériques.
- Gestion des valeurs NA et des cellules vides.
- Transformation des dates et des trimestres.
- Harmonisation des unités.
- Vérification des doublons.
- Vérification de la cohérence des données.
- Tri chronologique.

Transforme les données vers une structure exploitable par Spark SQL et MLlib.

Une structure possible pour l'analyse est :

| Champ | Description |
|---|---|
| date | Date de référence du trimestre |
| annee | Année |
| trimestre | Numéro du trimestre |
| indicateur | Nom de l'indicateur |
| categorie | Catégorie de l'indicateur |
| operateur | Opérateur, si applicable |
| valeur | Valeur numérique |
| unite | Unité de mesure |

Adapte cette structure aux données réellement disponibles.

Prépare également une table trimestrielle adaptée au Machine Learning.

### Règles importantes de qualité

- Ne remplace pas automatiquement les valeurs manquantes par zéro.
- Vérifie si certains indicateurs sont exprimés en milliers et d'autres en unités.
- Harmonise les unités avant toute comparaison.
- Ne mélange pas les pourcentages avec les nombres d'abonnements.
- Ne cumule pas les totaux avec leurs sous-catégories.
- Ne considère pas les abonnements comme des personnes uniques.
- Conserve la signification économique des indicateurs.
- Documente toutes les décisions de nettoyage.

Enregistre les données préparées au format Parquet.

## 8. Spark SQL et indicateurs décisionnels

Crée des vues temporaires Spark SQL et réalise des requêtes SQL pertinentes.

Calcule les indicateurs suivants lorsque les données le permettent :

### KPI globaux

- Nombre total d'abonnements Internet.
- Taux de pénétration Internet.
- Croissance trimestrielle.
- Croissance annuelle.
- Nombre d'abonnements ADSL.
- Nombre d'abonnements Internet mobile.
- Nombre d'abonnements fibre optique.

### Analyse concurrentielle

- Nombre d'abonnements par opérateur.
- Part de marché par opérateur.
- Évolution des parts de marché.
- Classement des opérateurs.
- Croissance par opérateur.

### Analyse technologique

- Évolution de l'ADSL.
- Évolution de l'Internet mobile.
- Évolution de la fibre optique.
- Répartition des abonnements par technologie.
- Comparaison des taux de croissance des technologies.

### Analyse temporelle

- Évolution trimestrielle.
- Évolution annuelle.
- Comparaison entre années.
- Identification des périodes de forte croissance.

Utilise notamment les fonctions Spark SQL suivantes lorsque cela est pertinent :

- SELECT.
- WHERE.
- GROUP BY.
- ORDER BY.
- SUM.
- AVG.
- CASE WHEN.
- LAG.
- Fonctions de fenêtrage.

### Formules principales

Taux de croissance trimestrielle :

`((Valeur actuelle - Valeur du trimestre précédent) / Valeur du trimestre précédent) × 100`

Taux de croissance annuelle :

`((Valeur actuelle - Valeur du même trimestre de l'année précédente) / Valeur du même trimestre de l'année précédente) × 100`

Part de marché :

`(Nombre d'abonnements de l'opérateur / Nombre total d'abonnements) × 100`

Protège les calculs contre les divisions par zéro et les valeurs manquantes.

Utilise les valeurs officielles du parc global lorsqu'elles sont disponibles.

Pour chaque indicateur, explique son intérêt pour la prise de décision.

Enregistre les résultats des analyses dans un format exploitable par le futur dashboard.

## 9. Spark Structured Streaming

Le dataset étant historique, réalise une simulation de l'arrivée progressive des données trimestrielles.

Cette approche est explicitement autorisée par le PDF du professeur.

### 9.1. Préparation du flux

Découpe les données préparées en plusieurs fichiers CSV, correspondant chacun à un trimestre.

Exemple :

- internet_2006_T1.csv
- internet_2006_T2.csv
- internet_2006_T3.csv

Utilise les périodes réellement disponibles dans le dataset.

### 9.2. Producteur de données

Crée un script Python `producer.py` permettant de déposer progressivement les fichiers trimestriels dans un dossier surveillé par Spark.

Le délai entre deux arrivées doit être configurable.

Le producteur doit :

- Respecter l'ordre chronologique.
- Utiliser uniquement les données réelles du dataset.
- Éviter de déposer plusieurs fois le même fichier.
- Afficher les fichiers envoyés.
- Permettre une démonstration rapide.

### 9.3. Consommateur Spark

Crée un script `streaming.py` utilisant réellement :

- `SparkSession`.
- `readStream`.
- Un schéma explicite.
- Des transformations Spark.
- `writeStream`.
- Un checkpoint.
- Une sortie persistante.

Le traitement doit permettre de :

- Recevoir les nouveaux trimestres.
- Vérifier la validité des données.
- Transformer les données reçues.
- Enregistrer les résultats au format Parquet.
- Suivre le nombre de lignes traitées.
- Suivre les micro-batches.
- Identifier le dernier trimestre reçu.

Utilise un mode de sortie compatible avec les opérations effectuées.

Si nécessaire, utilise `foreachBatch` pour exécuter des requêtes Spark SQL et actualiser les indicateurs à chaque micro-batch.

Évite les agrégations incorrectes calculées uniquement sur le dernier micro-batch lorsqu'un résultat cumulatif est attendu.

Prévois un mécanisme simple permettant de réinitialiser la simulation sans supprimer accidentellement les données sources.

### 9.4. Validation du streaming

Exécute réellement le producteur et le consommateur.

Vérifie que :

- Spark détecte les nouveaux fichiers.
- Les micro-batches sont exécutés.
- Les données sont correctement transformées.
- Les résultats sont enregistrés.
- Les checkpoints sont créés.
- Le traitement ne duplique pas les observations.

Documente les résultats des tests.

Ne présente pas ce flux comme une véritable source ANRT en temps réel. Il s'agit d'une simulation de streaming sur des données historiques réelles.

## 10. Machine Learning avec Spark MLlib

### 10.1. Objectif

Construire un modèle de régression permettant de prédire le nombre total d'abonnements Internet au Maroc pour le prochain trimestre.

La variable cible est le parc Internet global.

### 10.2. Feature Engineering

Construis les variables explicatives avec Spark :

- Année.
- Trimestre.
- Indice temporel.
- Nombre d'abonnements au trimestre précédent : lag_1.
- Nombre d'abonnements deux trimestres auparavant : lag_2.
- Nombre d'abonnements quatre trimestres auparavant : lag_4.
- Moyenne mobile des quatre trimestres précédents.
- Taux de croissance historique.

Adapte les variables au volume réellement disponible.

Utilise les fonctions de fenêtrage de Spark pour construire les variables historiques.

Toutes les variables explicatives doivent être connues avant le trimestre à prédire.

N'utilise jamais une variable calculée à partir de la valeur cible du trimestre à prédire.

Évite toute fuite de données.

### 10.3. Séparation des données

Utilise une séparation chronologique :

- Environ 80 % des premières observations pour l'entraînement.
- Environ 20 % des dernières observations pour le test.

N'utilise pas une séparation aléatoire pour cette série temporelle.

Affiche les périodes exactes et le nombre d'observations utilisées.

### 10.4. Entraînement

Utilise Spark MLlib avec :

- VectorAssembler.
- LinearRegression.
- Pipeline, si nécessaire.
- RegressionEvaluator.

Commence avec un modèle de régression linéaire simple.

Ne multiplie pas les algorithmes sans justification.

Si le modèle linéaire présente des limites importantes, tu peux tester un deuxième modèle MLlib, par exemple RandomForestRegressor, uniquement si le volume des données le permet.

Justifie les paramètres choisis.

### 10.5. Évaluation

Calcule les métriques suivantes sur les données de test :

- MAE.
- RMSE.
- R².

Compare les performances du modèle à une méthode de référence naïve :

`Prédiction du prochain trimestre = valeur du dernier trimestre connu`

Présente les résultats dans un tableau comparatif.

Produis une visualisation comparant :

- Les valeurs réelles.
- Les valeurs prédites par le modèle.
- Les valeurs prédites par la méthode naïve.

Analyse les erreurs et les limites du modèle.

Ne considère pas un R² élevé comme une preuve suffisante de la qualité du modèle.

Si le modèle ne dépasse pas la méthode naïve, indique-le clairement.

### 10.6. Prédiction du prochain trimestre

Utilise le dernier trimestre disponible pour construire les variables nécessaires à la prédiction du trimestre suivant.

Vérifie que la prédiction utilise uniquement des informations disponibles à la date de prévision.

Affiche :

- Le trimestre prédit.
- Le nombre d'abonnements estimé.
- La dernière valeur observée.
- La croissance estimée.
- Les limites de cette estimation.

Ne génère pas de prévision artificielle si les variables nécessaires ne peuvent pas être construites.

### 10.7. Sauvegarde

Enregistre :

- Le modèle Spark MLlib.
- Les métriques d'évaluation.
- Les prédictions du jeu de test.
- La prédiction du prochain trimestre.
- La configuration utilisée.

Ces résultats devront être réutilisables dans le dashboard Streamlit.

## 11. Notebook académique

Crée un notebook commenté et exécutable :

`notebooks/TelecomInsight_Morocco.ipynb`

Il doit contenir :

1. Présentation du projet.
2. Problématique.
3. Présentation du dataset.
4. Initialisation de Spark.
5. Exploration des données.
6. Nettoyage et transformation.
7. Spark SQL.
8. Indicateurs et visualisations.
9. Présentation du Structured Streaming.
10. Démonstration contrôlée du streaming.
11. Feature Engineering.
12. Entraînement MLlib.
13. Évaluation.
14. Prédiction.
15. Interprétation des résultats.
16. Limites et conclusion.

Le notebook doit être organisé avec des cellules Markdown explicatives et des cellules de code.

Il doit être exécutable dans l'ordre, sans dépendre de variables cachées ou d'une exécution manuelle préalable.

Évite les traitements streaming bloquants indéfiniment dans le notebook.

## 12. Validation obligatoire de l'étape 1

Avant de terminer cette étape, vérifie réellement :

- Le chargement du dataset.
- Le fonctionnement de Spark.
- La qualité des données préparées.
- L'exécution des requêtes Spark SQL.
- Le fonctionnement du producteur.
- Le fonctionnement de Structured Streaming.
- L'entraînement du modèle MLlib.
- Le calcul des métriques.
- La sauvegarde du modèle.
- L'exécution du notebook.

Présente ensuite un bilan contenant :

- Les fichiers créés.
- Les traitements réalisés.
- Les statistiques réelles du dataset.
- Les KPI obtenus.
- Les résultats du streaming.
- Les performances réelles du modèle.
- Les erreurs rencontrées et leurs corrections.
- Les limites identifiées.
- Les commandes permettant de reproduire les traitements.

Si certains tests ne peuvent pas être exécutés, explique pourquoi.

**ARRÊT OBLIGATOIRE : attends ma validation avant de commencer l'étape 2.**

---

# ÉTAPE 2 — APPLICATION ET LIVRAISON

Ne commence cette étape qu'après ma validation explicite de l'étape 1.

## 13. Dashboard Streamlit

Développe une application décisionnelle fonctionnelle nommée TelecomInsight Morocco.

Le dashboard doit utiliser les résultats réellement produits par Apache Spark.

Le backend de traitement doit reposer sur Spark.

Ne recrée pas les traitements principaux avec Pandas dans Streamlit.

Utilise un design professionnel, moderne, simple et responsive.

### Identité visuelle

- Couleur principale : bleu foncé.
- Couleur secondaire : bleu cyan.
- Fond clair.
- Cartes KPI lisibles.
- Graphiques interactifs.
- Navigation simple.
- Interface en français.

Organise le dashboard en trois pages.

### Page 1 — Vue globale du marché

Affiche :

- Parc Internet global.
- Taux de pénétration.
- Croissance trimestrielle.
- Croissance annuelle.
- Dernier trimestre disponible.
- Évolution historique du parc Internet.
- Évolution du taux de pénétration.
- Répartition des technologies Internet.

Ajoute des filtres par année et période.

### Page 2 — Analyse concurrentielle et technologique

Affiche :

- Parts de marché des opérateurs.
- Classement des opérateurs.
- Évolution des abonnements par opérateur.
- Comparaison Maroc Telecom, Orange et Inwi.
- Évolution de l'ADSL.
- Évolution de l'Internet mobile.
- Évolution de la fibre optique.
- Croissance par technologie.

Ajoute des filtres par période, opérateur et technologie, selon les données disponibles.

### Page 3 — Streaming et prédiction

Divise la page en deux sections.

**Section Streaming :**

- État réel du flux.
- Nombre de fichiers reçus.
- Nombre de lignes traitées.
- Nombre de micro-batches exécutés.
- Dernier trimestre reçu.
- Indicateurs actualisés.
- Historique des arrivées.

**Section Machine Learning :**

- Présentation du modèle.
- MAE.
- RMSE.
- R².
- Comparaison avec la méthode naïve.
- Graphique des valeurs réelles et prédites.
- Prédiction du prochain trimestre.
- Croissance estimée.
- Interprétation et limites.

N'affiche aucune métrique fictive.

Les indicateurs du streaming doivent provenir du traitement réel de Spark.

Les prédictions doivent provenir du modèle MLlib entraîné.

Gère correctement les cas où le streaming n'est pas lancé ou le modèle n'est pas encore disponible.

## 14. Tests et intégration

Teste réellement :

- Le lancement de l'application.
- Le chargement des données.
- Les trois pages.
- Les filtres.
- Les KPI.
- Les graphiques.
- La connexion aux résultats Spark.
- L'actualisation des données streaming.
- Le chargement du modèle.
- L'affichage des prédictions.
- La gestion des erreurs.

Corrige les problèmes rencontrés.

## 15. Databricks — Bonus

Le PDF indique que Databricks constitue un bonus.

Une fois le projet local fonctionnel, prépare une version compatible avec Databricks.

Adapte si nécessaire :

- Les chemins des fichiers.
- Le chargement des données.
- Les requêtes Spark SQL.
- Structured Streaming.
- Les checkpoints.
- L'entraînement MLlib.
- La sauvegarde des résultats.

Crée un notebook ou des instructions permettant de reproduire le pipeline sur Databricks.

Si un environnement Databricks est accessible, exécute réellement les traitements et documente les résultats.

Si aucun accès Databricks n'est disponible, prépare les fichiers et les instructions nécessaires, puis indique clairement que l'exécution n'a pas été vérifiée.

Ne prétends jamais que le bonus Databricks est réalisé si le fonctionnement n'a pas été démontré.

## 16. Rapport académique

Prépare un rapport structuré en français contenant :

1. Page de garde.
2. Introduction générale.
3. Contexte et problématique.
4. Présentation du dataset et de sa source.
5. Architecture du système.
6. Exploration et préparation des données.
7. Spark SQL et indicateurs décisionnels.
8. Spark Structured Streaming.
9. Machine Learning avec Spark MLlib.
10. Présentation du dashboard.
11. Résultats et interprétation décisionnelle.
12. Limites et perspectives.
13. Conclusion.
14. Références.

Le rapport doit s'appuyer exclusivement sur les traitements et les résultats réellement obtenus.

Explique les choix techniques sans ajouter de théorie inutile.

Ajoute des captures réelles de l'application et des résultats lorsque cela est possible.

Laisse des champs à compléter pour les noms des membres du groupe et les informations académiques non disponibles.

## 17. Préparation de la soutenance

Prépare une présentation synthétique d'environ 10 à 12 slides :

1. Titre et membres du groupe.
2. Contexte et problématique.
3. Dataset et source.
4. Architecture globale.
5. Exploration et prétraitement.
6. Spark SQL et KPI.
7. Structured Streaming.
8. Machine Learning.
9. Résultats et évaluation.
10. Dashboard Streamlit.
11. Démonstration et Databricks, si réalisé.
12. Conclusion et limites.

Pour chaque slide, prépare :

- Le contenu à afficher.
- Une courte explication orale.
- Les questions potentielles du jury.
- Les réponses correspondantes.

Prépare également un scénario de démonstration permettant de présenter successivement les données, les traitements Spark, le streaming, le modèle et le dashboard.

---

# STRUCTURE DU PROJET

## 18. Architecture des fichiers

Utilise une structure simple proche de celle-ci :

```text
TelecomInsight-Morocco/
│
├── agent.md
├── Enonce_Controle_Processus_Decisionnel_Big_Data.pdf
├── parc_internet.xlsx
│
├── data/
│   ├── raw/
│   ├── prepared/
│   ├── quarterly/
│   ├── streaming/
│   │   └── input/
│   └── processed/
│
├── notebooks/
│   └── TelecomInsight_Morocco.ipynb
│
├── src/
│   ├── __init__.py
│   ├── config.py
│   ├── spark_session.py
│   ├── preprocessing.py
│   ├── analytics.py
│   ├── producer.py
│   ├── streaming.py
│   └── train_model.py
│
├── models/
├── checkpoints/
├── results/
│
├── pages/
│   ├── 1_Analyse_Concurrentielle.py
│   └── 2_Streaming_Prediction.py
│
├── databricks/
├── reports/
├── tests/
│
├── app.py
├── requirements.txt
├── README.md
└── .gitignore
```

Adapte cette structure si nécessaire, mais conserve une architecture simple.

Ne crée pas de fichiers inutiles.

Les fichiers liés au dashboard, au rapport et à Databricks seront développés pendant l'étape 2.

## 19. Documentation README

Le fichier README.md doit contenir :

- Présentation du projet.
- Problématique.
- Source du dataset.
- Architecture.
- Technologies utilisées.
- Prérequis.
- Installation des dépendances.
- Commandes de préparation des données.
- Commandes d'exécution de Spark SQL.
- Commandes de lancement du streaming.
- Commandes d'entraînement du modèle.
- Commande de lancement du dashboard.
- Résultats obtenus.
- Limites.
- Instructions Databricks, si applicable.

Les commandes doivent correspondre aux fichiers réellement créés.

## 20. Livrables finaux

Le projet final doit respecter les livrables exigés dans le PDF :

- Code source de l'application.
- Instructions de lancement.
- Notebook commenté et exécutable.
- Dataset ou scripts de collecte.
- Lien officiel du dataset.
- Rapport présentant la démarche, les résultats et les limites.
- Présentation complète du projet.
- Démonstration fonctionnelle de l'application.

Databricks constitue un bonus facultatif.

## 21. Règles de travail de l'agent

Pendant toute la réalisation :

1. Analyse avant de coder.
2. Travaille directement dans le dossier du projet.
3. Réutilise les fichiers existants.
4. Ne modifie pas le dataset original.
5. Ne supprime pas les fichiers de l'utilisateur sans autorisation.
6. Exécute et teste le code produit.
7. Corrige les erreurs avant de poursuivre.
8. Ne fabrique aucun résultat.
9. Explique les décisions techniques importantes.
10. Signale les problèmes de qualité des données.
11. Maintiens une architecture simple.
12. Respecte le cahier des charges du professeur.
13. Ne commence pas l'étape 2 sans validation.
14. Privilégie un projet fonctionnel plutôt qu'un projet complexe.
15. Assure la reproductibilité des résultats.

Le volume du dataset peut être modeste. Ne prétends pas avoir traité des millions de lignes si ce n'est pas le cas. L'objectif académique est de démontrer correctement les technologies et le processus décisionnel Big Data.

## 22. Première action attendue

Commence maintenant par :

1. Inspecter le dossier du projet.
2. Lire intégralement le PDF du professeur.
3. Explorer le fichier Excel réel.
4. Vérifier l'environnement Python, Java et Spark.
5. Identifier les problèmes de qualité des données.
6. Présenter un plan d'implémentation court.
7. Réaliser l'étape 1.
8. Exécuter les tests.
9. Présenter les résultats réels.
10. Attendre ma validation.

Ne commence pas par développer le dashboard.

Ne te contente pas de proposer des instructions : réalise effectivement les traitements et crée les fichiers nécessaires.

**COMMENCE UNIQUEMENT L'ÉTAPE 1.**