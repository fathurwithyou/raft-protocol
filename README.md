<div align="center"> 
  <h1> Raft Consensus Algorithm Implementation </h1>
  <h3> Tugas Besar IF3130 Sistem Paralel dan Terdistribusi </h3>

![Java](https://img.shields.io/badge/Language-Java%2021-blue?logo=java&logoColor=white)
![Gradle](https://img.shields.io/badge/Build-Gradle-02303A?logo=gradle)
![Platform](https://img.shields.io/badge/Platform-Cross--Platform-lightgrey?logo=windows)
![Docker](https://img.shields.io/badge/Docker-Enabled-2496ED?logo=docker&logoColor=white)

![DEMO GIF](./doc/demo.gif)

![TEST IMG](./doc/test.jpg)

</div>

## Table of Contents

- [Deskripsi Program](#deskripsi-program)
- [Input](#input)
- [Output](#output)
- [Fitur Utama](#fitur-utama)
- [Tech Stack](#tech-stack)
- [Struktur Folder](#struktur-folder)
- [Getting Started: Requirement dan Instalasi](#getting-started-requirement-dan-instalasi)
- [Cara Menjalankan](#cara-menjalankan)
- [Status Fitur](#status-fitur)
- [Authors](#authors)

---

## Deskripsi Program

Program ini adalah implementasi **Raft Consensus Algorithm** untuk sistem terdistribusi. Raft adalah algoritma konsensus yang memungkinkan sekelompok server untuk menyetujui state, bahkan dalam kehadiran kegagalan. Implementasi ini mencakup:

- **Leader Election**: Pemilihan pemimpin di antara node-node dalam cluster
- **Log Replication**: Replikasi log state machine ke seluruh server
- **Safety & Liveness**: Menjamin konsistensi dan availability sistem

Sistem ini menyediakan API untuk:
- Menjalankan node Raft dalam cluster
- Melakukan operasi read/write melalui CLI client
- Monitoring dan debugging cluster state

---

## Input

- **Konfigurasi Node**: 
  - Address dan port node (contoh: `127.0.0.1 8001`)
  - Daftar peer nodes untuk membentuk cluster (contoh: `127.0.0.1:8002,127.0.0.1:8003`)

- **Perintah Client**:
  - Command untuk read/write ke key-value store
  - Contoh format: `SET myKey myValue`, `GET myKey`

---

## Output

- **Log Replication**: Visualisasi replikasi log dari leader ke follower
- **Election Event**: Informasi leader election dan term changes
- **State Changes**: Update pada state machine di setiap node
- **Response**: Hasil dari client requests (success/failure, value)

---

## Fitur Utama

- **Leader Election**: Otomatis memilih leader dengan random timeout
- **Log Replication**: Menjamin log consistency across all nodes
- **Heartbeat Mechanism**: Periodic heartbeat untuk maintain leader authority
- **Membership Change** (bonus): Dynamic cluster membership updates
- **Persistent State**: Menyimpan term, votedFor, dan log entries ke disk
- **CLI Client**: Interactive command-line interface untuk testing
- **Unit Testing**: Comprehensive test suite (bonus)

---

## Tech Stack

- **Bahasa**: Java 21
- **Build System**: Gradle
- **Transport**: HTTP/REST untuk inter-node communication
- **Persistence**: File-based state storage
- **Testing**: JUnit 5
- **Platform**: Cross-platform (Windows, Mac, Linux)

---

## Struktur Folder

```
app/
├── src/
│   ├── main/java/allyouneed/
│   │   ├── app/              # Entrypoints (server, client)
│   │   ├── raft/             # Raft algorithm implementation
│   │   ├── transport/        # HTTP communication layer
│   │   ├── kv/               # Key-value store
│   │   ├── config/           # Configuration management
│   │   ├── util/             # Utility classes
│   │   └── common/           # Shared DTOs
│   └── test/java/allyouneed/ # Unit tests
├── data/                     # Persisted Raft state (node-*)
└── build.gradle              # Gradle configuration
```

---

## Getting Started: Requirement dan Instalasi

#### 1. Wajib Menggunakan JDK 21

Untuk menjalankan program ini, pastikan sistem kamu telah ter-installed:

- [Java Development Kit (JDK) 21 atau lebih tinggi](https://www.oracle.com/java/technologies/downloads/#java21)

> Pastikan `java -version` menunjukkan Java 21 dari terminal atau command prompt.

#### 2. Clone dan Setup

```bash
git clone <repository-url>
cd tugas-besar-if3130-sistem-paralel-dan-terdistribusi-parallelisallyouneed
```

#### 3. Build Program

```bash
./gradlew clean build
```

#### 4. Catatan Platform

> **Linux/macOS**: Program dapat langsung dijalankan tanpa build tambahan.

> **Windows**: Untuk menjalankan di Windows, disarankan untuk:
> 1. Build project terlebih dahulu di Linux/WSL menggunakan `./gradlew clean build`
> 2. Atau gunakan Docker (recommended) yang sudah cross-platform compatible
> 
> Hal ini diperlukan karena Gradle wrapper (`gradlew`) yang di-generate di Linux memiliki format line ending (LF) yang berbeda dengan Windows (CRLF).

---

## Cara Menjalankan

### Menggunakan Docker (Recommended)

> **Cross-platform**: Docker approach bekerja di Linux, macOS, dan Windows tanpa perlu build tambahan.

#### 1. Build dan Start Cluster dengan Network Impairment

```bash
# Stop dan clean semua container lama (jika ada)
docker-compose down -v

# Build dan start cluster dengan network impairment
NETWORK_IMPAIRMENT=true docker-compose up -d --build

# Lihat logs
docker-compose logs -f
```

#### 2. Cek Status Cluster

Di terminal baru:
```bash
docker-compose ps
```

#### 3. Menjalankan CLI Client

Di terminal baru:
```bash
cd app
./gradlew run -PtargetMainClass=allyouneed.app.ClientCliApplication --args="localhost:8001,localhost:8002,localhost:8003"
```

Kemudian gunakan command seperti:
```
SET foo bar
GET foo
```

#### 4. Menjalankan Tanpa Network Impairment

```bash
docker-compose down -v
docker-compose up -d --build
docker-compose logs -f
```

### Eksperimen Membership Change (Add Node)

#### 1. Start cluster 3-node terlebih dahulu

```bash
# Dengan network impairment
NETWORK_IMPAIRMENT=true docker-compose up -d --build

# Atau tanpa network impairment
docker-compose up -d --build
```

#### 2. Tambahkan Node ke-4 ke cluster yang sedang berjalan

```bash
# Start node4 dengan profile add-node
docker-compose --profile add-node up -d node4

# Cek logs node4
docker-compose logs -f node4
```

#### 3. Add node4 ke cluster melalui CLI client

Di terminal baru:
```bash
cd app
./gradlew run -PtargetMainClass=allyouneed.app.ClientCliApplication --args="localhost:8001,localhost:8002,localhost:8003"

# Di dalam CLI, jalankan command (gunakan hostname Docker, bukan localhost):
add_member node4:8004
```

> **⚠️ Penting**: Gunakan hostname Docker `node4:8004`, bukan `localhost:8004`. Nodes dalam Docker network berkomunikasi menggunakan hostname container, bukan localhost.

#### 4. Verifikasi node4 sudah join cluster

```bash
# Cek logs semua nodes
docker-compose logs -f

# Cek status node4
docker-compose ps node4
```

#### 5. Cleanup setelah eksperimen

```bash
# Stop semua nodes termasuk node4
docker-compose --profile add-node down -v
```

### Menggunakan Gradle (Manual)

#### Build

```bash
./gradlew clean build
```

#### Menjalankan Node Raft (3-node cluster)

Terminal 1 - Node 1:
```bash
./gradlew :app:run --args="127.0.0.1 8001 127.0.0.1:8002,127.0.0.1:8003"
```

Terminal 2 - Node 2:
```bash
./gradlew :app:run --args="127.0.0.1 8002 127.0.0.1:8001,127.0.0.1:8003"
```

Terminal 3 - Node 3:
```bash
./gradlew :app:run --args="127.0.0.1 8003 127.0.0.1:8001,127.0.0.1:8002"
```

---

## Menjalankan Unit Tests

### Menggunakan Docker (Recommended)

```bash
# Run all tests
docker-compose --profile test run --rm test

# Run specific test class
docker-compose --profile test run --rm test ./gradlew test --tests "RaftElectionTest"
```

### Menggunakan Gradle (Manual)

```bash
# Run all tests
./gradlew test

# Run specific test class
./gradlew test --tests "RaftElectionTest"

# Run with detailed output
./gradlew test --info

# Generate test report (tersimpan di app/build/reports/tests/test/index.html)
./gradlew test --rerun-tasks
```

---

## Status Fitur

| Fitur               | Status |
|---------------------|--------|
| Heartbeat          | Done |
| Leader Election    | Done |
| Log Replication    | Done |
| Membership Change  | Done |
| Unit Testing (bonus)| Done |
| Transaction (bonus) | Done |
| Log Compaction (bonus)| Done |

---

## Authors

| Nama                     | NIM      |
| ------------------------ | -------- |
| Nathaniel Jonathan Rusli | 13523013 |
| Benedict Presley         | 13523067 |
| Muhammad Fathur Rizky    | 13523105 |
