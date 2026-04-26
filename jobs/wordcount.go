package jobs

import (
	"strconv"
	"strings"
	"unicode"

	"github.com/777yash/Distributed-MapReduce-Mini-Clone/shared"
)

func WordCountMap(filename string, content string) []shared.KeyValue {
	var results []shared.KeyValue

	words := strings.Fields(content)

	for _, word := range words {
		cleaned := cleanWord(word)

		if cleaned == "" {
			continue
		}

		results = append(results, shared.KeyValue{
			Key:   cleaned,
			Value: "1",
		})
	}

	return results
}

func cleanWord(word string) string {
	word = strings.ToLower(word)

	word = strings.TrimFunc(word, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})

	return word
}

func WordCountReduce(key string, values []string) string {
	total := 0

	for _, value := range values {
		count, err := strconv.Atoi(value)
		if err != nil {
			continue
		}
		total += count
	}

	return strconv.Itoa(total)
}

func GetWordCountFuncs() (func(string, string) []shared.KeyValue, func(string, []string) string) {
	return WordCountMap, WordCountReduce
}