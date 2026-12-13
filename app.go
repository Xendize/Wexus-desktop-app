package main

import (
	"archive/zip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	wailsruntime "github.com/wailsapp/wails/v2/pkg/runtime"
)

const serverAddress = "http://192.168.50.1"

type App struct {
	ctx    context.Context
	client *http.Client
}

type Volume struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type FileEntry struct {
	Name     string    `json:"name"`
	Dir      bool      `json:"dir"`
	Size     int64     `json:"size"`
	Modified time.Time `json:"modified"`
}

type StorageInfo struct {
	ID    string `json:"id"`
	Total uint64 `json:"total"`
	Free  uint64 `json:"free"`
}

type ConnectionStatus struct {
	Connected bool   `json:"connected"`
	Message   string `json:"message"`
}

type TransferProgress struct {
	Name      string  `json:"name"`
	Sent      int64   `json:"sent"`
	Total     int64   `json:"total"`
	Speed     float64 `json:"speed"`
	Done      bool    `json:"done"`
	Direction string  `json:"direction"`
}

type progressReader struct {
	reader    io.Reader
	app       *App
	name      string
	total     int64
	sent      int64
	direction string
	started   time.Time
	lastEmit  time.Time
	done      bool
}

func (r *progressReader) emit(done bool) {
	if r.done && !done {
		return
	}
	elapsed := time.Since(r.started).Seconds()
	var speed float64
	if elapsed > 0 {
		speed = float64(r.sent) / elapsed
	}
	wailsruntime.EventsEmit(r.app.ctx, "transfer-progress", TransferProgress{
		Name: r.name, Sent: r.sent, Total: r.total, Speed: speed, Done: done, Direction: r.direction,
	})
	if done {
		r.done = true
	}
}

func (r *progressReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 {
		r.sent += int64(n)
		if time.Since(r.lastEmit) >= 150*time.Millisecond || r.sent >= r.total {
			r.emit(r.sent >= r.total)
			r.lastEmit = time.Now()
		}
	}
	if err == io.EOF && !r.done {
		r.emit(true)
	}
	return n, err
}

func NewApp() *App {
	return &App{client: &http.Client{Transport: &http.Transport{
		Proxy:                 nil,
		MaxIdleConns:          10,
		IdleConnTimeout:       90 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
	}}}
}

func (a *App) startup(ctx context.Context) { a.ctx = ctx }

func (a *App) requestURL(endpoint string, query map[string]string) string {
	values := url.Values{}
	for key, value := range query {
		values.Set(key, value)
	}
	result := serverAddress + endpoint
	if len(values) > 0 {
		result += "?" + values.Encode()
	}
	return result
}

func (a *App) request(method, endpoint string, query map[string]string, body io.Reader, contentLength int64) (*http.Response, error) {
	req, err := http.NewRequestWithContext(a.ctx, method, a.requestURL(endpoint, query), body)
	if err != nil {
		return nil, err
	}
	if contentLength >= 0 {
		req.ContentLength = contentLength
	}
	return a.client.Do(req)
}

func responseError(resp *http.Response) error {
	defer resp.Body.Close()
	message, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if text := strings.TrimSpace(string(message)); text != "" {
		return fmt.Errorf("сервер ответил %s: %s", resp.Status, text)
	}
	return fmt.Errorf("сервер ответил %s", resp.Status)
}

func (a *App) TestConnection() ConnectionStatus {
	ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, serverAddress+"/api/v1/volumes", nil)
	if err != nil {
		return ConnectionStatus{Connected: false, Message: err.Error()}
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return ConnectionStatus{Connected: false, Message: "Не удалось подключиться к WEXUS One: " + err.Error()}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ConnectionStatus{Connected: false, Message: "Сервер вернул " + resp.Status}
	}
	return ConnectionStatus{Connected: true, Message: "Подключение установлено"}
}

func (a *App) GetVolumes() ([]Volume, error) {
	resp, err := a.request(http.MethodGet, "/api/v1/volumes", nil, nil, -1)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, responseError(resp)
	}
	defer resp.Body.Close()
	var result []Volume
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result, nil
}

func (a *App) GetFiles(volume, dir string) ([]FileEntry, error) {
	resp, err := a.request(http.MethodGet, "/api/v1/files", map[string]string{"volume": volume, "path": dir}, nil, -1)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, responseError(resp)
	}
	defer resp.Body.Close()
	var result []FileEntry
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	return result, nil
}

func (a *App) GetStorage(volume string) (StorageInfo, error) {
	resp, err := a.request(http.MethodGet, "/api/v1/storage", map[string]string{"volume": volume}, nil, -1)
	if err != nil {
		return StorageInfo{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return StorageInfo{}, responseError(resp)
	}
	defer resp.Body.Close()
	var result StorageInfo
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return StorageInfo{}, err
	}
	return result, nil
}

func (a *App) CreateDirectory(volume, remotePath string) error {
	resp, err := a.request(http.MethodPost, "/api/v1/directories", map[string]string{"volume": volume, "path": remotePath}, nil, 0)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusCreated {
		return responseError(resp)
	}
	resp.Body.Close()
	return nil
}

func (a *App) DeletePath(volume, remotePath string, isDir bool) error {
	return a.deletePathRecursive(volume, remotePath, isDir)
}

func (a *App) deletePathRecursive(volume, remotePath string, isDir bool) error {
	if isDir {
		entries, err := a.GetFiles(volume, remotePath)
		if err != nil {
			return fmt.Errorf("не удалось прочитать папку %q: %w", remotePath, err)
		}

		for _, entry := range entries {
			childPath := path.Join(remotePath, entry.Name)
			if err := a.deletePathRecursive(volume, childPath, entry.Dir); err != nil {
				return fmt.Errorf("не удалось удалить %q: %w", childPath, err)
			}
		}
	}

	resp, err := a.request(http.MethodDelete, "/api/v1/files", map[string]string{"volume": volume, "path": remotePath}, nil, -1)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusNoContent {
		return responseError(resp)
	}
	resp.Body.Close()
	return nil
}

func (a *App) MovePath(volume, from, to string) error {
	payload, _ := json.Marshal(map[string]string{"from": from, "to": to})
	resp, err := a.request(http.MethodPost, "/api/v1/move", map[string]string{"volume": volume}, strings.NewReader(string(payload)), int64(len(payload)))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusNoContent {
		return responseError(resp)
	}
	resp.Body.Close()
	return nil
}

func (a *App) UploadFile(volume, remoteDir string) (string, error) {
	localPath, err := wailsruntime.OpenFileDialog(a.ctx, wailsruntime.OpenDialogOptions{
		Title:   "Выберите файл для загрузки в WEXUS",
		Filters: []wailsruntime.FileFilter{{DisplayName: "Все файлы", Pattern: "*"}},
	})
	if err != nil {
		return "", err
	}
	if localPath == "" {
		return "", nil
	}
	file, err := os.Open(localPath)
	if err != nil {
		return "", err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return "", err
	}
	name := filepath.Base(localPath)
	reader := &progressReader{
		reader: file, app: a, name: name, total: info.Size(), direction: "upload",
		started: time.Now(), lastEmit: time.Now(),
	}
	reader.emit(false)
	remotePath := path.Join(remoteDir, name)
	resp, err := a.request(http.MethodPut, "/api/v1/content", map[string]string{"volume": volume, "path": remotePath}, reader, info.Size())
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusCreated {
		return "", responseError(resp)
	}
	resp.Body.Close()
	reader.emit(true)
	return name, nil
}

func (a *App) DownloadFile(volume, remotePath string) (string, error) {
	name := path.Base(remotePath)
	localPath, err := wailsruntime.SaveFileDialog(a.ctx, wailsruntime.SaveDialogOptions{
		Title:           "Сохранить файл из WEXUS",
		DefaultFilename: name,
	})
	if err != nil {
		return "", err
	}
	if localPath == "" {
		return "", nil
	}
	resp, err := a.request(http.MethodGet, "/api/v1/content", map[string]string{"volume": volume, "path": remotePath}, nil, -1)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", responseError(resp)
	}
	defer resp.Body.Close()
	out, err := os.Create(localPath)
	if err != nil {
		return "", err
	}
	total := resp.ContentLength
	reader := &progressReader{reader: resp.Body, app: a, name: name, total: total, direction: "download", started: time.Now(), lastEmit: time.Now()}
	reader.emit(false)
	_, copyErr := io.Copy(out, reader)
	closeErr := out.Close()
	if copyErr == nil {
		reader.emit(true)
	}
	if copyErr != nil {
		os.Remove(localPath)
		return "", copyErr
	}
	if closeErr != nil {
		os.Remove(localPath)
		return "", closeErr
	}
	return localPath, nil
}

type archiveFile struct {
	RemotePath  string
	ArchivePath string
	Size        int64
}

func (a *App) DownloadDirectory(volume, remoteDir string) (string, error) {
	rootName := path.Base(strings.TrimSuffix(remoteDir, "/"))
	if rootName == "." || rootName == "/" || rootName == "" {
		rootName = "WEXUS"
	}
	localPath, err := wailsruntime.SaveFileDialog(a.ctx, wailsruntime.SaveDialogOptions{
		Title:           "Скачать папку из WEXUS",
		DefaultFilename: rootName + ".zip",
		Filters:         []wailsruntime.FileFilter{{DisplayName: "ZIP-архив", Pattern: "*.zip"}},
	})
	if err != nil || localPath == "" {
		return localPath, err
	}

	var files []archiveFile
	var directories []string
	var collect func(string, string) error
	collect = func(remotePath, relative string) error {
		entries, err := a.GetFiles(volume, remotePath)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			childRemote := path.Join(remotePath, entry.Name)
			childRelative := path.Join(relative, entry.Name)
			if entry.Dir {
				directories = append(directories, rootName+"/"+filepath.ToSlash(childRelative)+"/")
				if err := collect(childRemote, childRelative); err != nil {
					return err
				}
			} else {
				files = append(files, archiveFile{RemotePath: childRemote, ArchivePath: rootName + "/" + filepath.ToSlash(childRelative), Size: entry.Size})
			}
		}
		return nil
	}
	if err := collect(remoteDir, ""); err != nil {
		return "", err
	}
	var total int64
	for _, file := range files {
		total += file.Size
	}

	out, err := os.Create(localPath)
	if err != nil {
		return "", err
	}
	zipWriter := zip.NewWriter(out)
	if _, err = zipWriter.Create(rootName + "/"); err != nil {
		out.Close()
		os.Remove(localPath)
		return "", err
	}
	for _, directory := range directories {
		if _, err = zipWriter.Create(directory); err != nil {
			zipWriter.Close()
			out.Close()
			os.Remove(localPath)
			return "", err
		}
	}
	progress := &progressReader{app: a, name: rootName + ".zip", total: total, direction: "download", started: time.Now(), lastEmit: time.Now()}
	progress.emit(false)
	for _, file := range files {
		resp, reqErr := a.request(http.MethodGet, "/api/v1/content", map[string]string{"volume": volume, "path": file.RemotePath}, nil, -1)
		if reqErr != nil {
			err = reqErr
			break
		}
		if resp.StatusCode != http.StatusOK {
			err = responseError(resp)
			resp.Body.Close()
			break
		}
		header := &zip.FileHeader{Name: filepath.ToSlash(file.ArchivePath), Method: zip.Deflate}
		writer, createErr := zipWriter.CreateHeader(header)
		if createErr != nil {
			err = createErr
			resp.Body.Close()
			break
		}
		counting := &archiveProgressReader{source: resp.Body, progress: progress}
		_, copyErr := io.Copy(writer, counting)
		resp.Body.Close()
		if copyErr != nil {
			err = copyErr
			break
		}
	}
	if err == nil {
		progress.emit(true)
	}
	zipErr := zipWriter.Close()
	closeErr := out.Close()
	if err == nil {
		err = zipErr
	}
	if err == nil {
		err = closeErr
	}
	if err != nil {
		os.Remove(localPath)
		return "", err
	}
	return localPath, nil
}

type archiveProgressReader struct {
	source   io.Reader
	progress *progressReader
}

func (r *archiveProgressReader) Read(p []byte) (int, error) {
	n, err := r.source.Read(p)
	if n > 0 {
		r.progress.sent += int64(n)
		if time.Since(r.progress.lastEmit) >= 150*time.Millisecond || (r.progress.total > 0 && r.progress.sent >= r.progress.total) {
			r.progress.emit(r.progress.total > 0 && r.progress.sent >= r.progress.total)
			r.progress.lastEmit = time.Now()
		}
	}
	return n, err
}
