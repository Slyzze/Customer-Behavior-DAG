# Customer Behavior DAG : engagement, RFM et rétention par cohorte

![Airflow](https://img.shields.io/badge/Airflow-2.8+-017CEE?logo=apacheairflow&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-SQL-29B5E8?logo=snowflake&logoColor=white)

Pipeline Airflow quotidien qui transforme le flux d'événements d'un site e-commerce (pages vues, ajouts au panier, achats) en objets analytiques prêts pour la BI : métriques de session, profil RFM de chaque client, segments de fidélité, statut d'activité et rétention par cohorte.

## Orchestration

```mermaid
flowchart LR
    A[load_events_incremental<br/>MERGE idempotent] --> B{check_events_not_empty}
    subgraph T [transforms]
        C[session_metrics] --> D[customer_metrics]
    end
    subgraph R [reporting]
        E[customer_behavior_report]
        F[cohort_retention]
    end
    B --> C
    D --> E
    D --> F
```

## Objets produits

| Objet | Grain | Contenu |
|---|---|---|
| `staging.events` | événement | Chargement incrémental de la veille, dédoublonné par `MERGE` sur `event_id` |
| `analytics.session_metrics` | session | Durée, pages vues, ajouts au panier, achats, chiffre d'affaires, conversion |
| `analytics.customer_metrics` | client | Fréquence, montant, panier moyen, récence, délai moyen entre deux commandes, taux de conversion |
| `analytics.customer_behavior_report` | client | Segment (Prospect, New, Returning, VIP) et statut (active, at_risk, churned) |
| `analytics.cohort_retention` | cohorte × mois | Part des clients d'une cohorte de premier achat qui rachètent N mois plus tard |

## Choix techniques

- **Idempotence** : la date logique `{{ ds }}` pilote le chargement et le `MERGE` évite les doublons, un run peut être relancé sans risque.
- **Contrôle qualité bloquant** : `SQLCheckOperator` arrête le pipeline si la partition du jour est vide, plutôt que de publier des indicateurs faux.
- **SQL séparé du Python** : chaque transformation est un fichier versionné et testable, le DAG ne contient que l'orchestration.
- **Statut d'activité** utile aux équipes CRM : les clients `at_risk` (90 à 180 jours sans achat) sont la cible des campagnes de réactivation.

## Structure

```
dags/customer_behavior.py
sql/
├── staging/load_events_incremental.sql
├── checks/events_not_empty.sql
├── transforms/create_session_metrics.sql
├── transforms/create_customer_metrics.sql
└── reporting/{customer_behavior_report,cohort_retention}.sql
```

## Lancer

1. Copier `dags/` dans le dossier des DAG et `sql/` dans `/opt/airflow/sql` (ou adapter `template_searchpath`).
2. Créer une connexion `snowflake_default` (ou modifier `WAREHOUSE_CONN_ID`).
3. Activer le DAG `customer_behavior` : exécution quotidienne à 3 h UTC.

## Évolution possible

Porter les transformations dans dbt (modèles incrémentaux, tests, documentation) et garder Airflow pour l'orchestration via `dbt build`, comme dans le projet [voix-du-client-nlp](https://github.com/Slyzze/voix-du-client-nlp).

---
Virgile Gasnier · Analytics Engineer · [Portfolio](https://slyzze.github.io)
