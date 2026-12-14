# Scénario de soutenance

**Durée cible · 8 minutes**. Ouvrir le diaporama en mode présentateur pour voir les notes, les questions potentielles et les réponses de chaque diapositive.

| Temps | Écran | Action et commentaire |
|---|---|---|
| 0:00–1:00 | Présentation et notebook | Poser la problématique. Montrer les dates bornant les 83 trimestres, le dictionnaire et les 183 cellules manquantes. |
| 1:00–2:15 | Vue globale | Montrer le parc de 44,306 millions au T3 2026. Choisir T1 2020 comme début, puis T4 2025 comme fin pour faire évoluer les quatre KPI. |
| 2:15–3:30 | Concurrence et technologies | Retirer puis rétablir un opérateur. Comparer les parts et le classement. Ouvrir Technologies, conserver la FTTH et basculer sur la croissance annuelle. |
| 3:30–5:30 | Structured Streaming | Sélectionner la simulation en cours. Déposer un fichier, attendre le micro-batch et repérer le dernier trimestre, les 18 lignes nouvelles et le fichier dans l’historique. |
| 5:30–7:00 | Machine Learning | Montrer le découpage chronologique, la référence naïve et le graphique. Présenter l’estimation de 45,82 millions pour le T4 2026 et son incertitude. |
| 7:00–8:00 | Conclusion | Résumer l’utilité décisionnelle et les limites. Mentionner le notebook Databricks comme intégration préparée si le bonus n’a pas été démontré. |

## Préparer la démonstration

Depuis la racine et dans le même environnement Spark, démarrer le dashboard et choisir un nom de simulation neuf. Laisser le consommateur ouvert dans un autre terminal.

```bash
python -m streamlit run app.py
python -m src.streaming --run jury --continu
```

Dans un troisième terminal, déposer le premier trimestre. Relancer la même commande pendant la soutenance pour ajouter le trimestre suivant. Chaque relance reprend au premier fichier absent.

```bash
python -m src.producer --run jury --delay 0 --limit 1
```

Après deux dépôts, le résultat attendu est de 36 lignes sur deux micro-batches, du T1 au T2 2006. Si la connexion au dashboard est interrompue, ouvrir le notebook exécuté et le graphique de comparaison, ou consulter le rejeu existant `validation-wsl`.

## Réponses à garder en tête

- **Pourquoi la pénétration dépasse-t-elle 100 % ?** Le numérateur compte des abonnements. Une personne peut en détenir plusieurs.
- **Pourquoi une évaluation chronologique ?** Une séparation aléatoire mélangerait les périodes et donnerait un test moins représentatif d’une prévision future.
- **Comment savoir si le modèle aide ?** Le comparer à la reconduction du dernier parc sur les mêmes trimestres. La MAE diminue de 6,1 %, mais l’erreur reste du même ordre que la hausse prévue.
- **D’où vient la cohérence de la reprise ?** Le checkpoint et le journal de la sortie fichiers permettent à Spark de reprendre les micro-batches déjà validés.

