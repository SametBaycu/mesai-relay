# MESAİ: SON VARDİYA — Oda Kodu Relay Sunucusu

Bu sunucu, oyuncuların **Radmin VPN / Hamachi / modem port açma olmadan** sadece 6 haneli **Oda Kodu** ile internetten bağlanabilmesini sağlar. Hiçbir harici Python paketi gerektirmez (saf Python 3.11+ standart kütüphanesi).

## Seçenek A — Ücretsiz Bulut Sunucusu (Önerilen — Herkesle Kalıcı Oynama)
1. Bu `relay_server/` klasörünü ücretsiz bir GitHub deposuna yükleyin.
2. **Render.com** (veya Railway / Fly.io) üzerinde **New Web Service** seçip `relay_server/` klasörünü bağlayın (`Dockerfile` ve `render.yaml` hazırdır, hiçbir ücret veya kart bilgisi istemez).
3. Render size `wss://sizin-servisiniz.onrender.com` şeklinde bir adres verecek.
4. Oyundaki `relay_config.json` dosyasına (veya Ana Menüdeki **Relay Adresi** kutusuna) bu `wss://...` adresini yazın.
5. Artık tek kişi bile Host olup **Oda Oluştur** diyebilir; arkadaşı sadece 6 haneli **Oda Kodu**nu girip bağlanır!

## Seçenek B — Kendi Bilgisayarında Çalıştırma (Yerel Test)
```bash
python relay_server/server.py
```
Varsayılan olarak `ws://127.0.0.1:8765` adresinde dinler. (İnternetten tünel açmak istersen `cloudflared tunnel --url http://localhost:8765` ile gelen `https://...trycloudflare.com` adresini `wss://...` yapıp Relay Adresine yazabilirsin.)
