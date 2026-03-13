# Workload Design: Event-Driven Order Processing System

## Deskripsi Proyek

Proyek ini merupakan implementasi sistem event-driven sederhana menggunakan Go dan RabbitMQ untuk memenuhi tugas Workload Design pada mata kuliah Arsitektur Aplikasi Web. Sistem ini dibuat untuk mendemonstrasikan bagaimana event dikirim, disimpan dalam queue, dan diproses oleh komponen lain secara asynchronous dan real-time menggunakan message broker.

Sistem yang dibuat mensimulasikan alur pemrosesan pesanan (order processing). Sebuah producer akan mengirim event seperti `order.created`, `order.paid`, dan `order.shipped` ke RabbitMQ. Event tersebut disimpan dalam queue, kemudian consumer akan membaca event dari queue dan memprosesnya secara real-time. Implementasi ini menunjukkan komunikasi berbasis event tanpa hubungan langsung antara producer dan consumer.

## Struktur Sistem

Struktur proyek terdiri dari dua komponen utama, yaitu producer dan consumer, serta satu queue pada RabbitMQ yang menjadi perantara komunikasi.

Producer bertugas membuat event dalam format JSON dan mengirimkannya ke queue. RabbitMQ menyimpan event tersebut sampai diambil oleh consumer. Consumer akan terus mendengarkan queue dan memproses setiap event yang masuk.

Struktur folder:

```
workload-design/
producer/
consumer/
screenshots/
README.md
```

## Arsitektur Event-Driven

Arsitektur yang digunakan merupakan contoh sederhana dari event-driven architecture. Pada arsitektur ini, komponen tidak saling memanggil secara langsung, melainkan berkomunikasi melalui event.

Alur kerja sistem:

1. Producer membuat event dalam format JSON.
2. Producer mengirim event ke RabbitMQ.
3. RabbitMQ menyimpan event di dalam queue.
4. Consumer mendengarkan queue.
5. Consumer menerima event dan memprosesnya secara real-time.

Dengan cara ini, producer dan consumer tidak saling bergantung secara langsung, sehingga sistem menjadi lebih fleksibel dan mudah dikembangkan.

## Asynchronous Messaging vs Request–Response

Pada implementasi ini digunakan komunikasi asynchronous. Producer mengirim event ke RabbitMQ dan langsung melanjutkan proses tanpa menunggu consumer. Event akan disimpan di dalam queue sampai consumer mengambilnya. Consumer kemudian memproses event satu per satu secara real-time.

Hal ini berbeda dengan komunikasi request–response, di mana satu komponen mengirim request langsung ke komponen lain dan biasanya menunggu jawaban. Pada request–response, kedua komponen harus aktif pada waktu yang sama, sedangkan pada asynchronous messaging komponen dapat berjalan secara terpisah dan tidak saling bergantung secara langsung.

Penggunaan message broker seperti RabbitMQ memungkinkan komunikasi antar komponen menjadi lebih longgar (loosely coupled) dan lebih mudah diskalakan.

## Demonstrasi Pengiriman Event

Untuk mendemonstrasikan sistem event-driven, producer mengirim beberapa event secara berurutan ke queue RabbitMQ. Event yang dikirim menggunakan format JSON yang berisi tipe event, id order, dan nama user.

Contoh event:

```json
{
  "type": "order.created",
  "order_id": 1,
  "user": "Alice"
}
```

Setelah event dikirim, consumer yang sedang berjalan akan langsung menerima event tersebut dan memprosesnya. Consumer juga menambahkan delay untuk mensimulasikan proses kerja sehingga terlihat bahwa event diproses secara real-time.

Pengujian dilakukan dengan mengirim lebih dari lima event. Dari hasil log terminal dapat dilihat bahwa producer tidak menunggu consumer selesai memproses event sebelum mengirim event berikutnya, sehingga komunikasi berjalan secara asynchronous.

## Cara Menjalankan Program

Pastikan RabbitMQ sudah terpasang dan berjalan pada komputer lokal.

Jalankan consumer terlebih dahulu:

```
go run ./consumer
```

Kemudian jalankan producer pada terminal lain:

```
go run ./producer
```

Producer akan mengirim beberapa event ke queue, dan consumer akan langsung menerima serta memproses event tersebut.

## Hasil Pengujian

Berikut adalah hasil pengujian ketika producer mengirim beberapa event dan consumer memproses event secara real-time.

### Output Producer

![producer](screenshots/producer.png)

### Output Consumer

![consumer](screenshots/consumer.png)

### Queue pada RabbitMQ

![queue](screenshots/queue.png)

Dari hasil pengujian dapat dilihat bahwa event berhasil dikirim oleh producer, disimpan di dalam queue RabbitMQ, dan diproses oleh consumer secara asynchronous dan real-time.

## Asumsi Implementasi

Dalam implementasi ini diasumsikan bahwa RabbitMQ berjalan pada alamat default:

```
amqp://guest:guest@localhost:5672/
```

Queue yang digunakan bernama:

```
order.events
```

Implementasi tidak menggunakan Docker atau web server agar sistem tetap sederhana dan mudah dijalankan pada lingkungan lokal.

## Penggunaan Generative AI

Dalam pengerjaan tugas ini digunakan alat berbasis Generative AI sebagai bantuan dalam proses pengembangan. ChatGPT digunakan untuk membantu memahami konsep event-driven architecture, memberikan referensi penggunaan RabbitMQ pada bahasa Go, serta membantu merapikan struktur kode dan dokumentasi. Implementasi akhir tetap diuji dan disesuaikan secara mandiri agar sesuai dengan kebutuhan tugas.
