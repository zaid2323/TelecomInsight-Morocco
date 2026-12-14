# Mission — Rédaction du rapport académique LaTeX

## 1. Contexte de la mission

Tu es un ingénieur Big Data, un rédacteur scientifique et un expert en rédaction de rapports académiques avec LaTeX.

Ta mission consiste à rédiger et à générer le rapport académique complet du projet TelecomInsight Morocco.

**Titre du projet :** Analyse et prédiction de l'évolution du marché de l'Internet au Maroc avec Apache Spark et Machine Learning.

**Module :** Processus décisionnel Big Data.

**Niveau :** 5e année cycle ingénieur IA et Data.

**Enseignants :** Pr. Boubker Sbihi et Pr. Ghizlane Bouahouat.

**Année universitaire :** 2026/2027.

**Source des données :** Agence Nationale de Réglementation des Télécommunications (ANRT), via le portail national data.gov.ma.

Le rapport doit présenter le travail effectivement réalisé, expliquer les choix techniques, illustrer les résultats et démontrer l'intérêt du système pour la prise de décision.

## 2. Analyse préalable des fichiers

Avant de commencer la rédaction, analyse intégralement le dossier du projet.

Lis le fichier agent.md, le PDF du cahier des charges du professeur, le fichier pfa_Rapport.pdf servant de référence stylistique, le dataset Excel, les notebooks, les scripts Python, les requêtes Spark SQL, les fichiers de résultats, les métriques du modèle MLlib, le code de l'application Streamlit et les éventuels notebooks Databricks.

Le fichier pfa_Rapport.pdf doit servir de référence pour la structure académique, la typographie, la mise en page, la présentation des chapitres, les tableaux, les figures et la manière d'intégrer les illustrations.

Ne réutilise pas son contenu scientifique, ses résultats, ses dates ou les informations de son ancien projet.

Le PDF du professeur constitue la référence principale concernant les exigences académiques.

Ne rédige pas le rapport uniquement à partir du plan initial du projet. Analyse les fonctionnalités réellement implémentées et les résultats effectivement obtenus.

## 3. Style rédactionnel obligatoire

Rédige le rapport intégralement en français, à l'exception de l'Abstract qui doit être rédigé en anglais.

Adopte un style académique, professionnel, naturel, explicatif et adapté à un étudiant en cinquième année du cycle ingénieur.

Utilise principalement la première personne du pluriel, notamment « nous avons réalisé », « nous avons adopté » et « notre approche ».

Le rapport doit être constitué essentiellement de paragraphes développés, cohérents, justifiés et reliés par des transitions naturelles.

N'utilise pas de listes à puces, de tirets ou d'énumérations successives dans le corps du rapport. Évite les environnements LaTeX itemize et enumerate. Transforme les énumérations en paragraphes explicatifs ou en tableaux structurés.

Conserve les titres de chapitres et les sections numérotées, mais évite la multiplication excessive des sous-sections.

Chaque section doit expliquer le contexte, le principe de fonctionnement, la méthode utilisée, la justification du choix technique et son application concrète dans notre projet.

Évite les définitions génériques trop longues, les répétitions, les formulations commerciales et les phrases sans valeur scientifique.

Privilégie une rédaction fluide qui démontre la compréhension des technologies utilisées plutôt qu'une simple description du code.

Chaque résultat présenté doit être accompagné d'une interprétation et, lorsque cela est pertinent, de son intérêt décisionnel.

## 4. Mise en forme LaTeX

Utilise la classe LaTeX report, au format A4, avec une taille de police de 12 points.

Inspire-toi de l'identité visuelle du rapport pfa_Rapport.pdf en conservant une présentation académique sobre.

Utilise des titres de chapitres et de sections en bleu foncé, un texte noir sur fond blanc, des marges équilibrées d'environ 2,5 cm, un interligne compris entre 1,15 et 1,3 et une police académique lisible.

Le texte doit être justifié avec une indentation cohérente des paragraphes.

Ajoute des en-têtes contenant le titre du chapitre courant et une numérotation claire des pages.

Utilise une numérotation romaine pour les pages préliminaires et une numérotation arabe pour le corps du rapport.

Les figures, tableaux et équations doivent être numérotés automatiquement.

Utilise notamment les packages graphicx, geometry, babel, fontenc, microtype, xcolor, titlesec, fancyhdr, booktabs, tabularx, longtable, caption, subcaption, float, amsmath, tikz, hyperref et listings lorsque cela est nécessaire.

Privilégie une compilation compatible avec Overleaf et TeX Live.

Ne surcharge pas le document avec des couleurs, des cadres décoratifs, des icônes ou des éléments graphiques inutiles.

Le rapport doit avoir l'apparence d'un véritable rapport d'ingénierie et non d'une présentation commerciale.

## 5. Organisation générale du rapport

Le rapport doit contenir uniquement quatre chapitres principaux, précédés des pages préliminaires et d'une introduction générale, puis suivis d'une conclusion générale et d'une bibliographie.

Vise environ 25 à 35 pages, sans ajouter de contenu artificiel pour atteindre ce volume.

### Pages préliminaires

Prépare une page de garde professionnelle inspirée du rapport de référence.

Elle doit contenir le logo de l'établissement s'il est disponible, le titre du projet, le module, les noms des membres du groupe, les enseignants, la filière, l'année universitaire et la ville.

Si certaines informations ne sont pas disponibles, laisse des champs clairement identifiés à compléter.

Ajoute une page de remerciements rédigée sous forme de paragraphes naturels et relativement courts.

Rédige un résumé en français présentant le contexte, la problématique, la méthodologie, les technologies utilisées, les principaux résultats et l'intérêt décisionnel du projet.

Ajoute les mots-clés pertinents.

Rédige ensuite un Abstract en anglais correspondant fidèlement au résumé français.

Génère automatiquement la table des matières, la liste des figures et la liste des tableaux.

Ajoute une liste des abréviations sous forme de tableau contenant uniquement les abréviations réellement utilisées dans le rapport, notamment ANRT, ADSL, FTTH, SQL, ML, KPI, MAE, RMSE et R².

### Introduction générale

Présente le contexte de la transformation numérique au Maroc et l'évolution du marché des télécommunications.

Explique l'intérêt de l'exploitation des données historiques pour comprendre la croissance des abonnements Internet, la concurrence entre les opérateurs et l'évolution des technologies d'accès.

Introduis progressivement la problématique du projet, les objectifs, l'approche adoptée et la contribution du système décisionnel développé.

Termine par un paragraphe annonçant les quatre chapitres du rapport.

L'introduction doit être rédigée uniquement sous forme de paragraphes cohérents.

---

# Chapitre 1 — Contexte général et conception du système

Commence par une courte introduction présentant les objectifs du chapitre.

## 1.1. Contexte, problématique et objectifs

Présente le marché de l'Internet au Maroc et les enjeux liés à son évolution.

Explique la problématique de l'analyse des données historiques, du suivi des opérateurs et de l'anticipation de la croissance du parc Internet.

Présente les objectifs du projet sous forme de paragraphes développés, sans liste à puces.

Explique l'intérêt du système pour les analystes, les opérateurs et les décideurs du secteur des télécommunications.

## 1.2. Présentation du jeu de données

Présente le dataset Parc de l'Internet publié par l'ANRT sur data.gov.ma.

Indique le lien officiel, la période réellement couverte, la fréquence trimestrielle, le nombre d'observations, les variables disponibles et les unités de mesure.

Insère un tableau récapitulatif des caractéristiques du dataset.

Ajoute un dictionnaire des données présentant les principales variables, leur description, leur type et leur unité.

Intègre une capture réelle du fichier Excel original et, si disponible, une capture de la fiche du dataset sur data.gov.ma.

Explique les particularités des données, notamment la distinction entre abonnements et utilisateurs uniques ainsi que la coexistence des indicateurs globaux et de leurs sous-catégories.

## 1.3. Choix technologiques et justification

Présente les technologies réellement utilisées dans le projet.

Explique Apache Spark, PySpark, Spark SQL, Spark Structured Streaming, Spark MLlib, Parquet, Streamlit et Databricks si ce dernier a effectivement été utilisé.

Pour chaque technologie, explique son principe, son rôle dans notre architecture et la raison de son utilisation.

Ne rédige pas un état de l'art théorique indépendant du projet.

Ajoute un tableau présentant les technologies, leurs versions réelles et leurs rôles respectifs.

## 1.4. Architecture globale du système

Présente l'architecture réelle de TelecomInsight Morocco.

Crée un schéma professionnel avec TikZ illustrant les flux entre la source ANRT, le fichier Excel, la préparation des données, Spark SQL, Structured Streaming, le stockage Parquet, Spark MLlib et le dashboard Streamlit.

Distingue clairement le traitement historique, l'ingestion simulée en temps réel et le pipeline de prédiction.

Les connexions entre les composants doivent correspondre à l'implémentation réelle.

Explique chaque composant et les échanges de données dans des paragraphes placés autour du schéma.

Ajoute éventuellement un schéma de l'organisation fonctionnelle du projet si celui-ci apporte une information complémentaire.

Termine le chapitre par une conclusion partielle introduisant le chapitre suivant.

---

# Chapitre 2 — Collecte, préparation et traitement Big Data

Commence par une introduction expliquant l'importance de la qualité des données et du traitement distribué.

## 2.1. Collecte et exploration des données

Présente la récupération du dataset depuis data.gov.ma, son format initial et la méthode de chargement.

Explique la conversion du fichier Excel vers un format compatible avec Spark.

Présente les résultats réels de l'analyse exploratoire : dimensions, types de données, valeurs manquantes, doublons, période couverte et unités de mesure.

Insère un tableau synthétique de l'état initial du dataset.

Ajoute des captures réelles du notebook montrant le chargement, le schéma Spark et les premières observations.

Accompagne chaque capture d'une explication.

## 2.2. Nettoyage et transformation avec Spark

Décris les problèmes rencontrés dans les données originales et les solutions réellement appliquées.

Explique la gestion des valeurs NA, la conversion des types, l'harmonisation des unités, la construction des dates trimestrielles et la transformation des données.

Présente les structures obtenues après le prétraitement.

Insère un tableau comparatif avant et après nettoyage.

Ajoute un schéma du pipeline de transformation des données.

Présente uniquement de courts extraits de code lorsqu'ils permettent de comprendre une transformation importante.

Explique le rôle du stockage Parquet et son intérêt dans le contexte de Spark.

## 2.3. Analyse décisionnelle avec Spark SQL

Explique le fonctionnement de Spark SQL et son utilisation dans notre projet.

Présente les vues temporaires, les agrégations, les fonctions de fenêtrage et les requêtes réellement exécutées.

Développe les principaux indicateurs décisionnels concernant le parc Internet global, le taux de pénétration, les taux de croissance, les parts de marché et les technologies Internet.

Présente les formules mathématiques des indicateurs importants avec les environnements LaTeX adaptés.

Ajoute un tableau présentant les KPI, leur formule, leur unité et leur intérêt décisionnel.

Intègre des graphiques construits à partir des données réelles, notamment l'évolution du parc Internet, la comparaison des opérateurs, les parts de marché et l'évolution de l'ADSL, de l'Internet mobile et de la fibre optique.

Chaque graphique doit être introduit et interprété dans le texte.

Ne te contente pas de décrire visuellement les courbes. Explique les tendances observées, les évolutions importantes et leur signification pour le marché.

## 2.4. Traitement en temps réel avec Spark Structured Streaming

Présente le principe du traitement en temps réel et la notion de micro-batch.

Explique pourquoi nous avons adopté une simulation de flux à partir de données historiques trimestrielles.

Précise que cette approche est autorisée par le cahier des charges du professeur.

Décris le fonctionnement du producteur de données, du répertoire surveillé, de readStream, des transformations Spark, de writeStream, des checkpoints et du stockage des résultats.

Crée un schéma TikZ représentant le fonctionnement réel du pipeline streaming.

Explique le rôle des checkpoints dans la reprise du traitement et la gestion de la progression du flux.

Présente les résultats des tests réellement exécutés.

Insère des captures réelles du producteur, des micro-batches, des logs Spark, des fichiers générés et des indicateurs actualisés.

Ajoute un tableau de validation du streaming présentant les tests effectués, les résultats attendus, les résultats observés et leur statut.

Ne présente jamais cette simulation comme une source ANRT réellement disponible en temps réel.

Termine le chapitre par une conclusion partielle.

---

# Chapitre 3 — Modélisation prédictive et évaluation

Commence par une introduction présentant l'objectif prédictif du projet.

## 3.1. Définition du problème de prédiction

Explique pourquoi la prédiction du nombre d'abonnements Internet constitue un problème de régression supervisée.

Présente la variable cible, les variables explicatives et l'horizon de prédiction.

Justifie le choix d'une prédiction trimestrielle en fonction de la fréquence réelle du dataset.

Explique les limites liées au nombre d'observations historiques.

## 3.2. Préparation des variables et Feature Engineering

Présente les variables effectivement construites pour le modèle, notamment les retards temporels, les moyennes mobiles et les variables calendaires.

Explique le principe des variables lag avec un exemple issu des données réelles.

Insère un tableau présentant les variables explicatives, leur définition et leur intérêt pour la prédiction.

Ajoute un schéma illustrant la construction des variables historiques.

Explique la séparation chronologique des données d'entraînement et de test ainsi que la prévention des fuites de données.

Présente les périodes et les effectifs réellement utilisés dans un tableau.

## 3.3. Entraînement du modèle avec Spark MLlib

Présente le ou les algorithmes réellement entraînés.

Si la régression linéaire a été retenue, explique son fonctionnement, son équation mathématique, ses coefficients et son intérêt dans le contexte de notre projet.

Présente le rôle de VectorAssembler et du pipeline MLlib.

Explique les paramètres réellement utilisés, leur signification et leur justification.

Ajoute un tableau des hyperparamètres et de la configuration d'entraînement.

Crée un schéma représentant le pipeline de modélisation, depuis les données préparées jusqu'à la sauvegarde du modèle.

Intègre une capture réelle de l'entraînement et des résultats obtenus.

N'ajoute pas de modèles qui n'ont pas été réellement implémentés.

## 3.4. Évaluation et interprétation des résultats

Présente les métriques MAE, RMSE et R² avec leurs formules mathématiques.

Explique leur signification dans le contexte de la prédiction du nombre d'abonnements Internet.

Présente un tableau comparatif contenant les performances réelles du modèle et celles de la méthode naïve.

Ajoute un graphique comparant les valeurs observées, les valeurs prédites et les résultats de la méthode de référence.

Analyse les erreurs de prédiction et les périodes où le modèle présente des difficultés.

Explique si le modèle apporte réellement une amélioration par rapport à la méthode naïve.

Présente la prédiction du prochain trimestre si celle-ci a effectivement été produite.

Interprète le résultat avec prudence et explique son intérêt potentiel pour la planification et la prise de décision.

Ne présente pas une estimation comme une certitude.

Termine le chapitre par une conclusion partielle synthétisant les performances et les limites du modèle.

---

# Chapitre 4 — Réalisation de l'application décisionnelle

Commence par une introduction présentant l'intégration des traitements Spark dans l'application finale.

## 4.1. Conception et architecture de l'application

Présente l'application TelecomInsight Morocco et ses objectifs fonctionnels.

Explique l'architecture du backend Spark, le stockage des résultats et le rôle de Streamlit dans la restitution des informations.

Présente les échanges entre l'interface utilisateur, les traitements Spark et le modèle MLlib.

Crée un schéma d'architecture applicative correspondant au code réellement développé.

Explique comment les données sont chargées, filtrées, actualisées et affichées.

## 4.2. Présentation des interfaces du dashboard

Présente chaque page réellement développée dans l'application.

Pour la page Vue globale du marché, explique les KPI, les graphiques, les filtres et leur intérêt pour comprendre l'évolution du marché Internet.

Pour la page Analyse concurrentielle et technologique, explique la comparaison des opérateurs, les parts de marché et l'évolution des technologies d'accès.

Pour la page Streaming et prédiction, explique les indicateurs de monitoring, l'actualisation des données, les performances du modèle et la restitution des prévisions.

Insère des captures d'écran réelles, lisibles et de bonne qualité de chaque page.

Présente également des captures détaillées des fonctionnalités importantes lorsque cela est nécessaire.

Chaque capture doit être précédée d'un paragraphe présentant la fonctionnalité et suivie d'un paragraphe expliquant son fonctionnement et son intérêt décisionnel.

Ne transforme pas cette section en une galerie d'images sans explication.

## 4.3. Tests fonctionnels et intégration Databricks

Présente les tests réellement réalisés sur le pipeline et l'application.

Explique la validation des données, des requêtes SQL, du streaming, du modèle MLlib, des filtres et des interfaces.

Ajoute un tableau de tests fonctionnels avec le scénario, le résultat attendu, le résultat observé et le statut.

Si le projet a été exécuté sur Databricks, explique l'environnement utilisé, l'adaptation des chemins, le chargement des données, l'exécution des notebooks et les résultats obtenus.

Intègre les captures réelles de Databricks.

Si Databricks n'a pas été exécuté, indique clairement qu'il s'agit d'une intégration préparée mais non validée.

Ne présente pas le bonus comme acquis sans preuve de fonctionnement.

## 4.4. Discussion, intérêt décisionnel et limites

Analyse la contribution globale du système développé.

Explique comment l'application permet de suivre l'évolution du marché, d'analyser la concurrence, d'identifier les tendances technologiques et d'anticiper la croissance des abonnements.

Présente les limites réelles du projet, notamment le volume des données, la fréquence trimestrielle, les valeurs manquantes, le caractère simulé du streaming et les limites de la modélisation prédictive.

Propose des perspectives d'amélioration réalistes sans prétendre qu'elles ont déjà été réalisées.

Termine par une conclusion partielle.

---

# Conclusion générale et perspectives

Rédige une conclusion générale sous forme de paragraphes développés.

Rappelle la problématique initiale, la méthodologie adoptée, les traitements Spark réalisés, les résultats du modèle et les fonctionnalités de l'application.

Explique dans quelle mesure les objectifs du projet ont été atteints.

Présente les principales contributions, les limites et les perspectives d'évolution.

Ne répète pas intégralement le contenu de l'introduction.

# Bibliographie

Crée un fichier references.bib contenant uniquement des références réelles et pertinentes.

Utilise notamment la fiche officielle du dataset sur data.gov.ma, les publications de l'ANRT et les documentations officielles d'Apache Spark, Spark SQL, Structured Streaming, MLlib, Streamlit et Databricks lorsque ces technologies sont utilisées.

Ajoute des citations bibliographiques dans les paragraphes concernés.

N'invente aucun auteur, article scientifique, DOI, lien ou date de publication.

# Annexes

Ajoute des annexes uniquement si elles sont utiles.

Elles peuvent contenir les commandes de lancement, des requêtes Spark SQL complémentaires, des extraits de code importants ou les résultats détaillés des tests.

Évite de reproduire l'intégralité du code source dans le rapport.

---

## 6. Captures d'écran obligatoires

Recherche d'abord toutes les captures d'écran existantes dans le dossier du projet.

Analyse leur contenu et sélectionne uniquement celles qui sont pertinentes pour le rapport.

Si certaines captures sont manquantes, lance réellement les notebooks, les scripts et l'application Streamlit pour produire les captures nécessaires, lorsque l'environnement le permet.

Utilise un navigateur automatisé comme Playwright si celui-ci est disponible et adapté.

Les captures doivent couvrir la source du dataset, l'exploration initiale, le prétraitement, les requêtes Spark SQL, le fonctionnement du streaming, l'entraînement du modèle, les résultats de l'évaluation et les interfaces Streamlit.

Ajoute les captures Databricks uniquement si l'environnement a réellement été utilisé.

Enregistre les captures dans le dossier figures/screenshots avec des noms explicites.

Utilise des images nettes, correctement recadrées et sans informations sensibles.

Ne génère jamais de fausses captures d'écran.

Si une capture ne peut pas être obtenue, signale son absence et demande-moi de la fournir si elle est indispensable.

## 7. Schémas et illustrations

Crée les schémas techniques directement avec TikZ afin d'obtenir des illustrations vectorielles de qualité.

Prévois un schéma d'architecture globale, un schéma du pipeline de préparation, un schéma du fonctionnement de Structured Streaming, un schéma du pipeline MLlib et un schéma de l'architecture applicative.

Utilise des rectangles sobres, des flèches claires, des couleurs harmonisées et des textes lisibles.

Les schémas doivent correspondre à l'architecture réellement implémentée.

Évite les schémas génériques téléchargés sur Internet lorsqu'un schéma spécifique au projet peut être créé.

Pour les graphiques statistiques, utilise exclusivement les résultats réels produits par le projet.

## 8. Règles de présentation des figures et tableaux

Chaque figure doit être centrée, numérotée, accompagnée d'une légende descriptive et référencée dans le texte avec label et ref.

Chaque tableau doit être numéroté, accompagné d'un titre explicite et introduit dans le texte.

Utilise booktabs et tabularx pour obtenir des tableaux professionnels, lisibles et correctement dimensionnés.

Évite les tableaux surchargés, les bordures verticales excessives et les couleurs trop fortes.

Respecte une précision numérique cohérente et indique systématiquement les unités.

Ne place jamais une figure sans explication ni interprétation.

Évite les captures d'écran de tableaux lorsqu'il est possible de reconstruire proprement les résultats sous forme de tableau LaTeX.

Les figures ne doivent pas être déformées, coupées ou trop petites pour être lues.

## 9. Structure des fichiers LaTeX

Crée le rapport dans un dossier reports/latex.

Utilise une organisation modulaire proche de celle-ci :

```text
reports/
└── latex/
    ├── main.tex
    ├── preamble.tex
    ├── references.bib
    ├── README.md
    │
    ├── frontmatter/
    │   ├── page_de_garde.tex
    │   ├── remerciements.tex
    │   ├── resume.tex
    │   ├── abstract.tex
    │   └── abreviations.tex
    │
    ├── chapters/
    │   ├── introduction.tex
    │   ├── chapitre1.tex
    │   ├── chapitre2.tex
    │   ├── chapitre3.tex
    │   ├── chapitre4.tex
    │   ├── conclusion.tex
    │   └── annexes.tex
    │
    ├── figures/
    │   ├── screenshots/
    │   ├── charts/
    │   ├── diagrams/
    │   └── logos/
    │
    └── Rapport_TelecomInsight_Morocco.pdf
```

Le fichier main.tex doit importer automatiquement les différents chapitres et générer les tables, les listes de figures et la bibliographie.

Tous les chemins doivent être relatifs.

Le projet LaTeX doit pouvoir être importé directement dans Overleaf.

## 10. Compilation et contrôle qualité

Compile réellement le rapport avec latexmk ou un moteur LaTeX compatible.

Corrige les erreurs de compilation, les références non résolues, les problèmes de bibliographie, les images manquantes, les tableaux dépassant les marges et les débordements de texte.

Vérifie visuellement toutes les pages du PDF final.

Assure-toi que la table des matières, la liste des figures, la liste des tableaux et les références croisées sont correctes.

Vérifie la cohérence des valeurs numériques entre le rapport, le notebook, les fichiers de résultats et le dashboard.

Vérifie également l'orthographe, la grammaire, les transitions entre les sections et l'absence de répétitions inutiles.

Si aucun compilateur LaTeX n'est disponible, produis les sources complètes compatibles avec Overleaf et indique clairement que la compilation locale n'a pas été vérifiée.

## 11. Livrables attendus

Le résultat final doit comprendre le dossier complet des sources LaTeX, le fichier main.tex, les quatre chapitres, les pages préliminaires, les captures d'écran réelles, les graphiques, les schémas TikZ, la bibliographie, le PDF compilé et une archive ZIP importable dans Overleaf.

Ajoute un fichier README.md expliquant comment compiler le rapport.

## 12. Consignes finales

Le rapport doit être explicatif sans être inutilement long.

Privilégie les paragraphes académiques, les tableaux comparatifs, les équations, les graphiques, les captures réelles et les schémas techniques.

N'utilise pas de listes à puces dans le corps du rapport.

Ne multiplie pas les chapitres et les sous-sections.

N'invente aucune donnée, aucun résultat, aucune métrique, aucun test et aucune fonctionnalité.

Ne copie pas le contenu scientifique de pfa_Rapport.pdf.

Ne modifie pas le code fonctionnel du projet uniquement pour l'adapter au rapport.

Le rapport doit refléter fidèlement le travail réalisé et respecter les exigences du professeur.

Commence maintenant par analyser les fichiers existants, identifier les résultats disponibles, récupérer les captures d'écran, construire les schémas, rédiger les quatre chapitres et générer le rapport LaTeX complet.

Ne te limite pas à proposer un plan. Crée réellement les fichiers LaTeX, compile le rapport si possible et vérifie la qualité du document final.