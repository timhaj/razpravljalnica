# Razpravljalnica - Distribuirana spletna storitev

Razpravljalnica je distribuirana spletna storitev za izmenjavo mnenj med uporabniki.

## Arhitektura

### Komponente

1. **Nadzorna ravnina**
   - Registracija vozlišč
   - Preverjanje dostopnosti (heartbeat)
   - Rekonfiguracija verige ob odpovedi oz. dodajanju

2. **Vozlišča strežnikov**
   - **Head**: Sprejema vse pisalne operacije
   - **Middle**: Replikacija in razdelitev naročnin
   - **Tail**: Bralne operacije

3. **Odjemalec**
   - Ustvarjanje uporabnikov in tem
   - Objavljanje sporočil
   - Všečkanje sporočil
   - Naročanje na teme


## Predpogoji

- Go 1.24.0
- Protocol Buffers compiler (protoc)

## Namestitev

```bash
git clone <repo-url>
cd <repo>

go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

go mod download

protoc --go_out=. --go-grpc_out=. proto/razpravljalnica.proto


mkdir bin
go build -o bin\control.exe control\main.go control\gui.go
go build -o bin\node.exe server\main.go server\node.go server\storage.go
go build -o bin\client.exe client\main.go client\tui_client.go
```

Za vsak slučaj, če se rabi:
```bash
go mod tidy
go mod download

go get google.golang.org/grpc
go get google.golang.org/protobuf
```


### 2. Quick demo:

Zaženi vsak ukaz v svojem terminalu:

```bash
bin\control.exe -port=50050

bin\node.exe -id=node1 -port=50051 -control=localhost:50050

bin\node.exe -id=node2 -port=50052 -control=localhost:50050

bin\node.exe -id=node3 -port=50053 -control=localhost:50050

bin\client.exe -control=localhost:50050
```