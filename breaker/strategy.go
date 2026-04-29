package breaker

import (
	"encoding/json"
	"os"
)

// SaveToCache salva o último resultado de sucesso em um arquivo local
func SaveToCache(filename string, data interface{}) error {
	file, err := json.MarshalIndent(data, "", " ")
	if err != nil {
		return err
	}
	return os.WriteFile(filename, file, 0644)
}

// LoadFromCache lê os dados do arquivo de backup quando a API falha
func LoadFromCache(filename string) interface{} {
	file, err := os.ReadFile(filename)
	if err != nil {
		return "Erro ao ler cache: nenhuma contingência disponível"
	}
	
	var data interface{}
	json.Unmarshal(file, &data)
	return data
}