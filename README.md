# Volen Charging Data (Günlük Otomatik TR Şarj Veri CDN’i)

Bu depo, **Volen** mobil uygulaması için Türkiye’deki elektrikli araç şarj istasyonlarını ve güncel `TL/kWh` fiyatlarını **günde 1 kez (06:00 TR)** otomatik olarak çeker, tekilleştirir ve GitHub Pages üzerinden mobil istemcilere sunar.

## 3 Adımda Aktifleştirme (Tek Seferlik)

1. GitHub’da **`EraySi/volen-charging-data`** adında **Public** boş bir repo aç.
2. Bu klasörden ilk push’u yap:
   ```bash
   cd /Users/eray/Desktop/CrApp/Volvo/volen-charging-data
   git remote add origin https://github.com/EraySi/volen-charging-data.git
   git push -u origin main
   ```
3. GitHub repo ayarlarından **Settings → Pages** bölümüne gir:
   - **Source:** `Deploy from a branch`
   - **Branch:** `main` · **Folder:** `/docs` → **Save**

~1 dakika içinde canlı CDN adresin hazır olur:
- `https://eraysi.github.io/volen-charging-data/api/index.json`
- `https://eraysi.github.io/volen-charging-data/api/tariffs.json`
- `https://eraysi.github.io/volen-charging-data/api/il/kocaeli.json`

## Manuel Tetikleme
GitHub’da **Actions → Daily Turkey EV Charging Sync → Run workflow** butonuna basarak istediğin an güncelleyebilirsin.
