# Queue & DLQ Doctor

**Kafka, RabbitMQ ve Redis Streams için yerel dead-letter inceleme ve kontrollü replay arayüzü.** Queue & DLQ Doctor, yapılandırılmış DLQ kaynaklarından sınırlı bir mesaj görünümü sunar; hata metinlerini sezgisel olarak gruplamaya, mesaj ayrıntılarını incelemeye ve açıkça eşlenmiş hedeflere mesaj kopyaları yayımlamaya yardımcı olur.

> **Replay bir kopyalama işlemidir, taşıma/silme değildir.** Başarılı replay kaynak DLQ girdisini silmez veya onaylamaz; hedefe yeni bir mesaj yayımlar. Hedef eşlemesi sunucu tarafındaki yapılandırmadan gelir. Belirsiz bir yayın sonucunda yeniden denemeden önce hedefi kontrol edin; yeniden deneme yinelenen kopya oluşturabilir.

![Dashboard: kuyruk özeti, demo uyarısı, kök neden grupları ve örnek hacim grafiği](docs/images/dashboard.png)

*Dashboard ekran görüntüsü: örnek sayılar ve trend grafiği demo/temsili içeriktir; canlı broker metriği olarak yorumlanmamalıdır.*

![Mesaj ayrıntısı: seçili dead-letter girdisinin payload ve bağlam incelemesi](docs/images/message-detail.png)

*Mesaj ayrıntısı ekran görüntüsü: örnek/demo verisi ve tarayıcıda maskelenmiş alanlar gösterilir. Bu maskeleme bir güvenlik sınırı değildir.*

## Neler sunar?

- **Tek panelde çoklu kaynak:** Kafka topic'leri, RabbitMQ kuyrukları ve Redis Streams için yapılandırılmış bağlayıcılar.
- **Sınırlı DLQ anlık görüntüsü:** mesaj kimliği, broker/kaynak, hata nedeni, deneme bilgisi ve payload gibi mevcut alanlarla arama, broker/durum filtresi ve inceleme. Bu görünüm tam kuyruk derinliği veya tarihsel telemetri değildir.
- **Hata kümeleri ve retryable ipucu:** metin tabanlı sezgisel sınıflandırma, benzer hata nedenlerini gruplandırmaya ve triage'a yardımcı olur; otomatik kök neden analizi veya güvenli yeniden deneme garantisi değildir.
- **Açık hedef eşlemesiyle replay:** seçilen mesajları tekli/toplu biçimde yapılandırılmış hedefe kopyalar. Eşleme yoksa sunucu yazmayı reddeder.
- **Replay işleri:** sonuçları ve başarı/başarısızlık durumlarını arayüzde gösterir. Kayıtlar yalnızca çalışan sunucu sürecinin belleğinde tutulur.
- **Tarayıcı tarafı maskeleme kuralları ve JSON dışa aktarma:** seçilen alan adları görünüm ve dışa aktarma için maskelenebilir. Bu bir erişim kontrolü veya sunucu tarafı gizlilik sınırı değildir.
- **Demo arayüzü ve JSON demo içe aktarma:** broker yapılandırılmadan örnek veriyle arayüzü keşfetmeye imkân verir. İçe aktarma yalnızca demo örnek listesine ekler; broker'a yazmaz.

## Mimari ve veri akışı

Uygulama Node.js/Express sunucusu ile aynı kaynaktan sunulan HTML/CSS/JavaScript arayüzünden oluşur. Sunucu ortam değişkenlerini okur ve KafkaJS, AMQP/Management HTTP ve Redis istemcileri kullanan adaptörleri yapılandırır. Mesaj listeleme istekleri yapılandırılmış adaptörlere sınırlı okuma yaptırır; görüntülenen mesaj kimlikleri için opak replay başvuruları sunucu belleğinde kısa süre saklanır. Replay isteği bu başvuruları kullanarak mesajları broker bazında gruplar ve adaptör üzerinden tanımlanmış hedefe kopyalar.

Bağlı broker yapılandırması yoksa `/api/health` demo modunu bildirir ve `/api/messages` boş canlı mesaj listesi döndürür; arayüz demo örneklerini ve görsel özetleri gösterebilir. Bu örnek kartlar, grafikler ve sayılar gerçek broker telemetrisi değildir. Yapılandırılmış ama erişilemeyen broker demo verisi gibi değerlendirilmemeli; bağlantı hatası/uyarı durumu oluşturur.

## Gereksinimler

- **Node.js 20 veya üzeri** (package.json `engines` gereksinimi).
- npm.
- Canlı kullanım için erişilebilir broker(lar) ve geçerli kaynak/hedef tanımları. Docker Compose ile broker yığını denemek isterseniz Docker Engine ve Compose eklentisi gerekir.

## Hızlı başlangıç: demo arayüzü

Broker olmadan, `.env` dosyası oluşturmadan:

```sh
npm ci
npm start
```

Ardından <http://localhost:8000> adresini açın. Bu modda gerçek broker mesajı veya replay yapılmaz; arayüzdeki örnek içerik demo olarak işaretlenir. `npm run dev` Node watch modu ile geliştirme sunucusunu başlatır.

## Canlı broker ile yerel çalıştırma

Önce broker servislerinizi başlatın. Örnek ayarları kopyalayıp **kendi ortamınıza göre düzenleyin**:

```sh
cp .env.example .env
npm ci
npm start
```

Windows PowerShell için `.env` kopyalama komutu:

```powershell
Copy-Item .env.example .env
```

Tarayıcı: <http://localhost:8000>. `.env.example` yerel broker adresleriyle gelir. Broker'lar çalışmıyorsa yapılandırılmış bağlantı hata verir; demo moduna geçmek için broker adreslerini ve kaynak listelerini boş bırakın veya `.env` dosyası oluşturmayın. `.env` gizli/ortama özel değerler içerebilir; repoya eklemeyin.

### Broker ve replay hedeflerini yapılandırma

Tam değişken listesi `.env.example` içindedir. Bir adaptörün canlı kullanımı için broker adresi/bağlantı bilgisi ve ilgili DLQ kaynak listesi ayarlanır. Birden fazla kaynak virgülle ayrılır; replay hedefleri JSON nesnesi olarak açıkça kaynak-hedef eşlemesiyle verilir:

```dotenv
# Kafka: bootstrap adresi, DLQ topic listesi ve kaynak -> hedef topic
KAFKA_BROKERS=localhost:9092
KAFKA_DLQ_TOPICS=orders.process.dlq
KAFKA_REPLAY_TOPIC_MAP={"orders.process.dlq":"orders.process"}
KAFKA_CLIENT_ID=queue-deadletter-studio
KAFKA_SSL=false
# İsteğe bağlı SASL: mekanizma, kullanıcı ve parola
KAFKA_SASL_MECHANISM=
KAFKA_SASL_USERNAME=
KAFKA_SASL_PASSWORD=

# RabbitMQ: AMQP yayın bağlantısı ve Management API okuma erişimi
RABBITMQ_URL=amqp://guest:guest@localhost:5672/
RABBITMQ_MANAGEMENT_URL=http://localhost:15672
RABBITMQ_MANAGEMENT_USER=guest
RABBITMQ_MANAGEMENT_PASSWORD=guest
RABBITMQ_VHOST=/
RABBITMQ_DLQ_QUEUES=payments.retry.dlq
RABBITMQ_REPLAY_QUEUE_MAP={"payments.retry.dlq":"payments"}

# Redis Streams: bağlantı URL'si ve stream eşlemesi
REDIS_URL=redis://localhost:6379
REDIS_DLQ_STREAMS=notifications.email.dlq
REDIS_REPLAY_STREAM_MAP={"notifications.email.dlq":"notifications.email"}

# İsteğe bağlı görünüm sınırı (1–1000; varsayılan 250)
MAX_MESSAGES=250
HOST=127.0.0.1
PORT=8000
```

Kendi üretim/yerel broker kimlik bilgilerinizi örnek değerlerle değiştirmeden kullanmayın. Kaynak/hedef adlarının broker'da mevcut ve doğru olduğuna emin olun. Yapılandırma değişikliklerinden sonra sunucuyu yeniden başlatın.

### Adaptör davranışı ve dikkat edilmesi gerekenler

- **Kafka:** KafkaJS ile topic'lerden sınırlı mesaj okur; inceleme consumer offset'i commit etmez. Replay aynı key/değeri ve header'ları eşlenmiş topic'e yayımlar. Hedef topic ve gereken partition'lar önceden mevcut olmalıdır. SSL ve isteğe bağlı SASL değişkenleri desteklenir.
- **RabbitMQ:** okuma RabbitMQ Management HTTP API üzerinden `ack_requeue_true` ile yapılır; yayın AMQP confirm channel kullanır. Hedef kuyruk önceden bulunmalıdır ve Management API izni gerekir. Okuma mesajı yeniden kuyruğa koyduğundan eşzamanlı tüketicilerle etkileşim veya sıra etkisi oluşabilir.
- **Redis Streams:** kaynaklar `XREVRANGE` ile okunur, eşlenmiş hedef stream'e yeni `XADD` girdisi yazılır. Hedef, mesaj içeriğinden seçilmez; yapılandırılmış eşleme kullanılır. Yeni kayda kaynak/istek bağlamı eklenir.

Adaptör bazında teknik ayrıntılar ve API sözleşmesi için [`server/README.md`](server/README.md) dosyasına bakın.

## Docker Compose (hazırlanmış, doğrulanmamış)

`compose.yaml`, tek bir yerel deneme yığını için Kafka, RabbitMQ Management, Redis ve uygulama servislerini tanımlar. Aşağıdaki komutlar **önerilen kullanım akışıdır; bu Compose yığını geliştirme ortamında uçtan uca çalıştırılarak doğrulanmamıştır**:

```sh
docker compose up --build -d
docker compose ps
# Servisler sağlıklı olduktan sonra örnek mesajları oluşturur:
docker compose exec app npm run seed
```

Ardından <http://localhost:8000> adresini açıp yenileyin. Seed komutu Kafka topic'lerini ve RabbitMQ kuyruklarını gerektiğinde oluşturur, her broker'a örnek DLQ mesajı ekler. **Her çalıştırma yeni örnek mesaj ekleyebilir.** İşi bitirince:

```sh
docker compose down
```

Compose içindeki kullanıcı/parolalar yalnızca yerel örnek değerleridir. Compose konfigürasyonu burada Docker ile çalıştırılmadığı için servis başlatma, healthcheck ve seed akışının çalışacağı garanti edilmez. Host üzerinde uygulama çalıştırıp Compose ile yalnızca broker'ları başlatmak isterseniz `docker compose up -d kafka rabbitmq redis` komutunu kullanabilir; host `.env` adresleri için Compose portlarını ve `.env.example` eşlemelerini esas alabilirsiniz. Bu alternatif de burada uçtan uca doğrulanmamıştır.

## Replay kopyalama semantiği ve güvenli kullanım

1. Önce kaynak listelerini ve kaynak-hedef eşlemelerini kontrol edin; arayüzde gösterilen hedefi onaylamadan seçili mesajları göndermeyin.
2. Replay hedefe **yeni kopya** yayımlar. Kaynak DLQ kaydı korunur; bu hareket/acknowledge veya exactly-once teslim değildir.
3. Aynı isteğin aynı `requestId` ile yinelenmesi, sunucu sürecinde önbellek geçerliyken yinelenen API işlemini engellemeye/sonucu geri döndürmeye yarar. Bu kayıt kalıcı değildir ve broker genelinde idempotency sağlamaz.
4. Sunucu hatası veya zaman aşımı, broker'ın yazıyı almadığını kesin kanıtlamaz. Sonuç belirsizse körlemesine tekrar göndermek yerine hedef kuyruğu/stream'i/topic'i kontrol edin.
5. `retryable` etiketi ve hata grupları sezgiseldir; mesajı tekrar işlemenin güvenli, zararsız veya iş açısından doğru olduğuna dair karar değildir.

## HTTP API

Sunucu aynı-origin arayüzüyle birlikte şu yerel JSON uçlarını sağlar:

| Yöntem ve yol | İşlev |
| --- | --- |
| `GET /api/health` | Yapılandırılmış adaptörlerin sağlık/bağlantı durumunu ve genel modu (`live`, `configured-unavailable` veya `demo`) döndürür; kimlik bilgilerini döndürmez. |
| `GET /api/messages?limit=250` | Yapılandırılmış kaynaklardan sınırlı mesaj görünümü alır. Limit `MAX_MESSAGES` ile sınırlandırılır (1–1000; varsayılan 250). Kısmi okuma uyarıları/erişilemeyen modunu bildirebilir. |
| `POST /api/replay` | `{ "requestId": "safe-id-001", "ids": ["message-id"] }` gövdesiyle 1–500 mesaj kimliğini eşlenmiş hedefe kopyalar. Eksik/eski mesaj başvuruları için `409`, geçersiz gövde için `400`, kısmi başarısızlıkta `207` dönebilir. |
| `GET /api/jobs` | Mevcut süreçte tutulan en fazla 100 son replay işi kaydını döndürür. |

## Arayüzdeki özelliklerin kapsamı

- **Overview / Dead-letter queue:** mevcut sınırlı mesaj görünümünü arama, broker/durum filtresi ve gruplarla inceleme. Sayılar, anlık görünüm sınırları nedeniyle gerçek tam kuyruk derinliği değildir.
- **Replay jobs:** replay sonuçlarını ve süreç içi iş geçmişini izleme. Yeniden başlatmada geçmiş kaybolur.
- **Masking rules:** tarayıcıdaki yerel depolamada tutulan seçili anahtar adlarını görünüm ve JSON dışa aktarma sırasında maskeleme. API ham payload döndürdüğü için bunu gizlilik/güvenlik kontrolü saymayın; serbest metin ve eşleşmeyen alanlar maskelenmeyebilir. Dışa aktarılan dosyayı paylaşmadan önce inceleyin.
- **JSON import:** yalnızca demo modundaki yerel örnek listeye ekleme; broker'a import veya yayın yapmaz.
- **Grafikler:** demo trendi temsili örnek veridir. Canlı modda tarihsel broker metriği toplanmadığından canlı zaman serisi gösterilmez.
- **Demo butonları ve örnek uyarılar:** görsel deneme amaçlıdır; broker'a gerçek replay veya yazma gerçekleştirmez.

## Testler

Tüm Node testlerini çalıştırın:

```sh
npm test
```

Test paketi API davranışları, hata sınıflandırma/normalizasyonu, replay idempotency belleği ve sahte istemcilerle adaptör davranışlarını kapsar. Gerçek Redis Streams entegrasyon testi varsayılan olarak atlanır. Çalışan test Redis'i için:

```sh
REDIS_TEST_URL=redis://127.0.0.1:6379 npm test
```

Test benzersiz geçici stream'ler oluşturur ve sonunda siler. PowerShell:

```powershell
$env:REDIS_TEST_URL='redis://127.0.0.1:6379'; npm test
```

## Bilinen sınırlar ve güvenlik

- **Gerçek broker doğrulaması:** gerçek Redis 7.0 sunucusunda panelden okuma ve replay denendi; hedefte yeni kayıt oluştu, kaynak DLQ kaydı korundu. Test paketi ayrıca `REDIS_TEST_URL` verilince gerçek Redis entegrasyon testi çalıştırır. Kafka ve RabbitMQ adaptörleri gerçek broker üzerinde test edilmedi; RabbitMQ okuması sahte HTTP yanıtlarıyla sınandı. **Docker Compose uçtan uca çalıştırılmadı/doğrulanmadı.**
- **Yerel/güvenilir ağ içindir:** varsayılan dinleme adresi `127.0.0.1`; kimlik doğrulama ve yetkilendirme yoktur. Güvenilmeyen ağa/internete açmayın. Compose uygulama portunu host loopback'ine bağlasa da bu, uygulamaya kimlik doğrulama eklemez.
- **Bellek içi durum:** mesaj replay başvuruları 10 dakika TTL ve en fazla 5.000 kayıtla; aynı `requestId` sonuçları 10 dakika TTL ve en fazla 1.000 kayıtla tutulur. Replay iş günlüğü süreçte en fazla 100 kayıt saklar. Süreç yeniden başlayınca hepsi kaybolur. Kalıcı idempotency, denetim günlüğü veya broker'lar arası exactly-once garantisi yoktur.
- **Sınırlı görünüm ve sezgisel etiketler:** mesaj listeleme tam DLQ taraması değildir; geçmiş metrik/telemetri toplanmaz. Kök neden gruplaması ve `retryable` değerlendirmesi metin tabanlıdır.
- **Maskeleme sınırı:** tarayıcı arayüzündeki maskeleme sunucu API'sinden ham payload alınmasını engellemez.
- **Üretim kapsamı dışı:** burada kalıcı iş kuyruğu, rol tabanlı erişim, üretim yetkilendirmesi, kalıcı audit, tam kuyruk metrikleri veya güvenli otomatik retry iddiası yoktur.

---

Bu depo, dead-letter triage ve kopya replay akışını yerel bir arayüzde deneyimlemek için hazırlanmış bir portföy/prototip çalışmasıdır; üretim operasyon aracı olarak konumlandırılmamalıdır.
