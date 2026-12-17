# DataOps: dirty_store_transactions pipeline

```text
GitHub repo (dev --PR+review--> main)
        │  Git DAG bundle (30 sn'de bir main'i çeker)
        ▼
Airflow 3.4.0 ── deploy_watcher (2 dk'da bir): main'de yeni commit var mı?
        │            └─ varsa → dirty_store_transactions_pipeline'ı tetikler
        ▼
dirty_store_transactions_pipeline
  1. upload_raw_to_bronze        RustFS dataops-bronze/raw/dirty_store_transactions.csv (yoksa yükler)
  2. deploy_app_to_spark_client  dataops_app/ → spark_client:/home/ssh_train/dataops_app (SFTP, otomatik)
  3. install_requirements        SSHOperator: pip install --target libs (sadece requirements değişince)
  4. clean_and_load_to_postgres  SSHOperator: pandas temizleme → traindb.public.clean_data_transactions (full load)
```

## Repo yapısı
| Yol | Ne |
|:---|:---|
| `dags/dirty_store_transactions_pipeline.py` | Ana DAG (SSHOperator ile spark_client'ta çalışır) |
| `dags/deploy_watcher.py` | CD tetikleyicisi: main'e her merge'de pipeline'ı çalıştırır |
| `dataops_app/clean_transactions.py` | Pandas temizleme + Postgres full load |
| `dataops_app/requirements.txt` | spark_client'ta kurulacak kütüphaneler |

## Temizleme kuralları
| Sorun (veride görülen) | Çözüm |
|:---|:---|
| `New York(`, `Miami%`, `Denver ` | Harf ve boşluk dışındakiler silinir → 5 temiz şehir |
| `72619323C`, `12345678[` | İlk 8 rakam alınır |
| `$29.14` | `$` silinir, sayıya çevrilir (NUMERIC(10,2)) |
| Eksik fiyat | `sp = mrp - discount` ilişkisinden tamamlanır |
| Eksik şehir | Aynı `store_id`'nin diğer satırlarından tamamlanır |
| Bozuk tarih / store_id / product_id | NULL yapılır, satır atılır |
| Negatif fiyat, `mrp ≠ sp + discount` | Satır atılır |
| Tekrarlar | Normalizasyondan sonra `drop_duplicates` (37.853 → 5.941 satır) |
| Kolon adları | `STORE_ID` → `store_id`, `Date` → `date` |

Yükleme tek transaction'da yapılır: `CREATE TABLE IF NOT EXISTS` → `TRUNCATE` → `INSERT`. `traindb` yoksa script oluşturur.

## Kurulum
Repo: https://github.com/alperenkaracete/dataops_assignement (private)

### 1. Altyapı (`canli/dataops/week14` klasörü)
Tüm `docker compose` komutları **`canli/dataops/week14`** klasöründe çalıştırılır.
`reference_notes/airflow3` kullanılmaz: orada `config/certs/ca-bundle.crt` yok ve HTTPS istekleri sertifika hatası verir.

`infra/` klasöründeki iki dosya week14 klasöründekilerin yerine kondu (eskileri `.bak` olarak yedeklendi):
- `docker-compose.yaml`: bundle `${GITHUB_REPO_URL}` repo'sunu okur. `rustfs_conn`, `spark_ssh_conn` ve `postgres_traindb` bağlantıları env değişkeni olarak eklendi.
- `requirements.txt`: `apache-airflow-providers-ssh` eklendi.

`canli/dataops/week14/.env`:
```text
AIRFLOW_UID=1000
AIRFLOW_FERNET_KEY=<anahtar>
GITHUB_REPO_URL=https://github.com/alperenkaracete/dataops_assignement.git
```

### 2. GitHub
```bash
cd ~/Desktop/de15_week14_docs/dataops_assignment/repo
git init
git remote add origin https://github.com/alperenkaracete/dataops_assignement.git

# main: sadece README ve .gitignore
git add README.md .gitignore && git commit -m "init"
git branch -M main
git push -u origin main

git checkout -b dev
git add . && git commit -m "pipeline: pandas cleaning + DAGs"
git push -u origin dev
```
- **Settings → Branches → Add rule (main)**: *Require a pull request before merging* + *Require approvals: 1*.
  Not: GitHub kendi PR'ını onaylamana izin vermez. Bir arkadaşını collaborator ekleyip reviewer yap.

### 3. Airflow'u başlat ve GitHub bağlantısını ekle
```bash
cd ~/Desktop/de15_week14_docs/canli/dataops/week14
docker compose up --build -d
docker compose exec airflow-scheduler airflow connections add github_conn \
  --conn-type git --conn-host https://github.com/alperenkaracete/dataops_assignement.git \
  --conn-login alperenkaracete --conn-password <PAT>
docker compose restart airflow-dag-processor
```

### 4. spark_client Python kontrolü
```bash
docker compose exec airflow-scheduler sshpass -p Ankara06 ssh -o StrictHostKeyChecking=no \
  ssh_train@spark_client 'which python3; python3 -m pip --version'
```
`python3` bulunamazsa tam yolunu Airflow Variable olarak gir: **Admin → Variables** → `spark_client_python` = `/tam/yol/python3`.

### 5. PR → merge → otomatik çalışma
GitHub'da `dev → main` PR aç, onaylat, merge et. Sonrası otomatik:
1. ≤30 sn: Git bundle yeni commit'i çeker, DAG'lar görünür.
2. ≤2 dk: `deploy_watcher` yeni commit'i görür ve pipeline'ı tetikler.

### 6. Doğrulama
```bash
docker compose exec postgres psql -U airflow -d traindb \
  -c "SELECT count(*) FROM public.clean_data_transactions;"   # 5941
docker compose exec airflow-scheduler airflow dags list | grep dataops_repo
```

Pipeline otomatik olarak main dal�na yap�lan her merge sonras� �al���r.
