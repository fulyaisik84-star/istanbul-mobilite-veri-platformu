-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.
CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru,
       b.tarih,
       b.saat,
       b.ort_arac,
       g.ort_arac AS gecen_hafta,
       ROUND(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik AS b
JOIN lake.gold.kopru_saatlik AS g
  ON b.kopru = g.kopru
 AND b.saat = g.saat
 AND g.tarih = DATE_SUB(b.tarih, 7);

-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.

SELECT kopru,
       ROUND(AVG(ABS(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;
-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap: EXPLAIN çıktısında BroadcastHashJoin ve BuildRight görünüyor.
-- Spark sağ taraftaki geçen hafta kayıtlarını yayınlıyor. Kaynak tablonun
-- disk boyutu 208,1 KB. Bu küçük boyut, yayınlama stratejisini destekliyor.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap: Haftalık tablo 1 dosyadan oluşuyor ve dosya boyutu 262,7 KB.
-- Tarihe göre partition eklemem. Sorgu saat 03.00'ü yıl boyunca karşılaştırıyor.
-- Tarihe bölmek bu küçük tabloyu çok sayıda küçük dosyaya ayırır ve bu sorguda gün atlamayı sağlamaz.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap:Yavuz Sultan Selim Köprüsü. Gece 03.00'te haftalık ortalama mutlak fark 13,1 araçla beş köprü arasında en yüksek.
