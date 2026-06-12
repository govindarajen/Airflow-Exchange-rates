# Projet Final — Suivi des taux de change multi-devises

Plateforme d'orchestration Airflow pour l'ingestion, le stockage, la
transformation, le contrôle qualité et l'analyse des taux de change
multi-devises via l'API [Frankfurter](https://api.frankfurter.app).

## Architecture

```mermaid
flowchart TD
    A[API Frankfurter] -->|HTTP GET| B[extract_exchange_rates]
    B --> C[store_raw]
    B --> D[transform_rates]
    D --> E[quality_checks]
    E -->|Valides| F[load_valid]
    E -->|Rejetés| G[load_rejected]
    F --> H[detect_variations]
    F --> I[update_execution_log]
    G --> I
    H --> I
```

## Prérequis

- Docker & Docker Compose
- Git
- Navigateur web (pour Airflow UI et Metabase)

## Démarrage rapide

```bash
git clone <votre-repo>

docker compose up -d

#    URL  : http://localhost:8080
#    User : airflow
#    Pass : airflow
```

## Configuration

### Variables Airflow (à définir dans Admin → Variables)

| Variable | Valeur par défaut | Description |
|---|---|---|
| `exchange_base_currency` | `EUR` | Devise de base |
| `exchange_target_currencies` | `USD,GBP,JPY,CHF,CAD` | Devises cibles |
| `alert_threshold_pct` | `2.0` | Seuil d'alerte (%) |
| `freshness_threshold_hours` | `24` | Fraîcheur max (heures) |

### Connexion PostgreSQL

La connexion `postgres_default` est automatiquement configurée via la
variable d'environnement `AIRFLOW_CONN_POSTGRES_DEFAULT`.

## Connexion au PostgreSQL par Docker command 

```bash
docker compose exec postgres psql -U airflow -d airflow
```


## Tables PostgreSQL

| Table | Rôle |
|---|---|
| `raw_exchange_rates` | Stockage brut de la réponse API |
| `exchange_rates` | Données structurées (1 ligne / paire / date) |
| `rejected_records` | Cimetière des lignes invalides |
| `data_quality_log` | Journal des contrôles qualité |
| `alert_variations` | Alertes de variations excessives |
| `execution_log` | Journal d'exécution du pipeline |

### Vues KPI

| Vue | Description |
|---|---|
| `v_kpi_daily_trend` | Évolution quotidienne avec moyenne glissante 7j |
| `v_kpi_volatility_30d` | Paires les plus volatiles sur 30 jours |
| `v_kpi_recent_alerts` | Dernières alertes de variation |
| `v_kpi_execution_summary` | Résumé des exécutions récentes |

## Détail du DAG : `exchange_rate_pipeline`

Exécution toutes les 6 heures. 8 tâches organisées séquentiellement :

### 1. `extract_exchange_rates`
- **Rôle** : Interroge l'API Frankfurter
- **Timeout** : 30s — **Retries** : 3 (backoff exponentiel)
- **Chemin d'échec** : Exception levée → retry automatique

### 2. `store_raw`
- **Rôle** : Insère la réponse JSON brute dans `raw_exchange_rates`
- **Timeout** : 10s — **Retries** : 2

### 3. `transform_rates`
- **Rôle** : Transforme le JSON en lignes (base, target, rate, date)
- **Timeout** : 15s — **Retries** : 2

### 4. `quality_checks`
- **Rôle** : 5 dimensions de contrôle qualité
  - **Complétude** : champs obligatoires présents
  - **Cohérence** : base ≠ target, taux > 0
  - **Fraîcheur** : date ≤ seuil configurable
  - **Unicité** : pas de doublon existant
  - **Structure** : schéma attendu respecté
- **Timeout** : 30s — **Retries** : 1
- Journalise chaque contrôle dans `data_quality_log`
- Sépare les lignes valides / rejetées

### 5. `load_valid`
- **Rôle** : Insère les lignes valides dans `exchange_rates` (idempotent)
- **Timeout** : 30s — **Retries** : 2
- Utilise `ON CONFLICT DO NOTHING` pour l'idempotence

### 6. `load_rejected`
- **Rôle** : Charge les rejets dans `rejected_records` (cimetière)
- **Timeout** : 15s — **Retries** : 1

### 7. `detect_variations`
- **Rôle** : Compare avec la dernière valeur connue
- **Seuil** : 2.0% (configurable)
- **Justification du seuil** : 2% capture les mouvements significatifs
  du Forex sans générer de faux positifs sur le bruit quotidien standard
  (0.3–0.8% pour les paires majeures)
- **Timeout** : 30s — **Retries** : 2

### 8. `update_execution_log`
- **Rôle** : Enregistre les métriques d'exécution
- **Timeout** : 15s — **Retries** : 2
- **Champs** : statut, lignes reçues/valides/rejetées/insérées


Les lignes invalides sont tracées avec leur motif de rejet et chargées
dans le cimetière (`rejected_records`). Les contrôles sont journalisés
dans `data_quality_log` avec leur statut (PASS/FAIL).

## Captures d'écran attendues (livrables)

- [ ] UI Airflow — Graph View d'une exécution réussie
- [ ] PostgreSQL — SELECT sur chaque table
- [ ] Table de logs (`execution_log`)
- [ ] Table d'alertes (`alert_variations`)
- [ ] KPIs sur Metabase
