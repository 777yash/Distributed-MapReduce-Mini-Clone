package shared

import (
	"bufio"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

func GenerateID(prefix string) string {
    timestamp := time.Now().UnixNano()
    randomPart := rand.Intn(99999)
    return fmt.Sprintf("%s-%d-%d", prefix, timestamp, randomPart)
}

func HashKey(key string, numReducers int) int {
    hasher := fnv.New32a()
    hasher.Write([]byte(key))
    hashValue := int(hasher.Sum32())
    if hashValue < 0 {
        hashValue = -hashValue
    }
    return hashValue % numReducers
}

func ReadFile(filePath string) (string, error) {
    content, err := os.ReadFile(filePath)
    if err != nil {
        return "", fmt.Errorf("failed to read file %s: %w", filePath, err)
    }
    return string(content), nil
}

func ReadLines(filePath string) ([]string, error) {
    file, err := os.Open(filePath)
    if err != nil {
        return nil, fmt.Errorf("failed to open file %s: %w", filePath, err)
    }
    defer file.Close()

    var lines []string
    scanner := bufio.NewScanner(file)
    for scanner.Scan() {
        line := strings.TrimSpace(scanner.Text())
        if line != "" {
            lines = append(lines, line)
        }
    }

    if err := scanner.Err(); err != nil {
        return nil, fmt.Errorf("error reading lines from %s: %w", filePath, err)
    }

    return lines, nil
}

func WriteFile(filePath string, content string) error {
    dir := filepath.Dir(filePath)
    if err := os.MkdirAll(dir, 0755); err != nil {
        return fmt.Errorf("failed to create directory %s: %w", dir, err)
    }

    err := os.WriteFile(filePath, []byte(content), 0644)
    if err != nil {
        return fmt.Errorf("failed to write file %s: %w", filePath, err)
    }
    return nil
}

func IntermediateFileName(jobID string, mapTaskNum int, reduceTaskNum int) string {
    return filepath.Join(IntermediateDir, jobID, fmt.Sprintf("mr-%d-%d.json", mapTaskNum, reduceTaskNum))
}

func WriteIntermediateFile(filePath string, pairs []KeyValue) error {
    dir := filepath.Dir(filePath)
    if err := os.MkdirAll(dir, 0755); err != nil {
        return fmt.Errorf("failed to create intermediate directory: %w", err)
    }

    file, err := os.Create(filePath)
    if err != nil {
        return fmt.Errorf("failed to create intermediate file %s: %w", filePath, err)
    }
    defer file.Close()

    encoder := json.NewEncoder(file)
    for _, pair := range pairs {
        if err := encoder.Encode(pair); err != nil {
            return fmt.Errorf("failed to encode key-value pair: %w", err)
        }
    }
    return nil
}

func ReadIntermediateFile(filePath string) ([]KeyValue, error) {
    file, err := os.Open(filePath)
    if err != nil {
        return nil, fmt.Errorf("failed to open intermediate file %s: %w", filePath, err)
    }
    defer file.Close()

    var pairs []KeyValue
    decoder := json.NewDecoder(file)
    for decoder.More() {
        var pair KeyValue
        if err := decoder.Decode(&pair); err != nil {
            return nil, fmt.Errorf("failed to decode key-value pair: %w", err)
        }
        pairs = append(pairs, pair)
    }
    return pairs, nil
}

func SortKeyValues(pairs []KeyValue) {
    sort.Slice(pairs, func(i, j int) bool {
        return pairs[i].Key < pairs[j].Key
    })
}

func GroupByKey(pairs []KeyValue) map[string][]string {
    groups := make(map[string][]string)
    for _, pair := range pairs {
        groups[pair.Key] = append(groups[pair.Key], pair.Value)
    }
    return groups
}

func OutputFileName(jobID string, reduceTaskNum int) string {
    return filepath.Join(OutputDir, jobID, fmt.Sprintf("out-%d.txt", reduceTaskNum))
}

func LogInfo(component string, message string, args ...interface{}) {
    formatted := fmt.Sprintf(message, args...)
    log.Printf("[INFO]  [%s] %s", component, formatted)
}

func LogError(component string, message string, args ...interface{}) {
    formatted := fmt.Sprintf(message, args...)
    log.Printf("[ERROR] [%s] %s", component, formatted)
}

func LogDebug(component string, message string, args ...interface{}) {
    formatted := fmt.Sprintf(message, args...)
    log.Printf("[DEBUG] [%s] %s", component, formatted)
}

