package main

import (
	"encoding/csv"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"time"
)

const (
	TARGET_SIZE int64  = 200 * 1024 * 1024
	DATA_PATH   string = "/data/events.csv"
)

func main() {
	maxUserId, err := strconv.Atoi(os.Getenv("MAX_USER_ID"))
	if err != nil {
		panic(fmt.Errorf("Ошибка при чтении параметра MAX_USER_ID: %v", err))
	}

	maxAmount, err := strconv.Atoi(os.Getenv("MAX_AMOUNT"))
	if err != nil {
		panic(fmt.Errorf("Ошибка при чтении параметра MAX_AMOUNT: %v", err))
	}

	file, err := os.Create(DATA_PATH)
	if err != nil {
		panic(fmt.Errorf("Ошибка создания csv: %v", err))
	}

	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	var types = []string{"page_view", "add_to_cart", "purchase"}

	header := []string{"event_id", "user_id", "type", "produced_at", "amount"}
	if err := writer.Write(header); err != nil {
		panic(fmt.Errorf("Ошибка при записи заголовков в csv-файл: %v", err))
	}

	var id int64
	var size int64
	var currUserId int64

	for size < TARGET_SIZE {
		id++
		currUserId++

		eventId := strconv.FormatInt(id, 10)
		userId := strconv.FormatInt((currUserId-1)%int64(maxUserId)+1, 10)

		eventType := types[rand.IntN(3)]
		now := time.Now()

		amount := strconv.FormatInt(rand.Int64N(int64(maxAmount)+1), 10)

		record := []string{
			eventId,
			userId,
			eventType,
			now.UTC().Format(time.RFC3339Nano),
			amount,
		}

		if id%10000 == 0 {
			record[4] = "bad_amount"
		}
		if err := writer.Write(record); err != nil {
			panic(fmt.Errorf("Ошибка при записи данных в csv-файл: %v", err))
		}

		if id%1000 == 0 {
			writer.Flush()
			if err := writer.Error(); err != nil {
				panic(err)
			}

			info, err := file.Stat()
			if err != nil {
				panic(err)
			}
			size = info.Size()
		}
	}

	writer.Flush()
	if err := writer.Error(); err != nil {
		panic(fmt.Errorf("Ошибка при сохранении данных в csv-файл: %v", err))
	}
}
