package jobs

import (
	"path/filepath"
	"sort"
	"strings"
	"unicode"

	"github.com/777yash/Distributed-MapReduce-Mini-Clone/shared"
)

func InvertedIndexMap(filename string, content string) []shared.KeyValue {
	var results []shared.KeyValue

	justFilename := filepath.Base(filename)

	words := strings.Fields(content)

	seen := make(map[string]bool)

	for _, word := range words {
		cleaned := invertedIndexCleanWord(word)

		if cleaned == "" {
			continue
		}

		if seen[cleaned] {
			continue
		}

		seen[cleaned] = true

		results = append(results, shared.KeyValue{
			Key:   cleaned,
			Value: justFilename,
		})
	}

	return results
}

func invertedIndexCleanWord(word string) string {
	word = strings.ToLower(word)

	word = strings.TrimFunc(word, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})

	return word
}

func InvertedIndexReduce(key string, values []string) string {
	fileSet := make(map[string]bool)

	for _, filename := range values {
		if filename != "" {
			fileSet[filename] = true
		}
	}

	var files []string
	for filename := range fileSet {
		files = append(files, filename)
	}

	sort.Strings(files)

	return strings.Join(files, ",")
}

func GetInvertedIndexFuncs() (func(string, string) []shared.KeyValue, func(string, []string) string) {
	return InvertedIndexMap, InvertedIndexReduce
}