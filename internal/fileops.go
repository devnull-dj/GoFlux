package internal

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/dhirendraj-cmd/multiFiles-copying-project/hash"
)


var (
	ErrCompute = errors.New("compute error")
	ErrFile    = errors.New("file error")
	ErrVerify  = errors.New("verify error")
)


type copyResult struct{
	IsHashed bool
	Err error
}

func hashCopyFile(srcFile *os.File, srcPath, destPath string) error{
	_, err := hash.ComputeHash(srcFile.Name())
		if err!=nil{
			return fmt.Errorf("Error while opening file for hashing %w", err)
		}
		defer srcFile.Close()

		
		// creates same src file at destination
		destFile, err := os.OpenFile(
			destPath,
			os.O_WRONLY | os.O_CREATE | os.O_EXCL,
			0644,
		)
		if err != nil {
			return fmt.Errorf("failed to create destination file: %w", err)
		}
		defer destFile.Close()

		
		// copying the file from src to dest
		fmt.Println("Starting copying process......")
		_, err = io.Copy(destFile, srcFile)
		if err!=nil{
			return fmt.Errorf("Error while copying file from src file %v to dest file %v. The Error is %w", srcPath, destPath, err)
		}


		// flush file metadataa to disk means copy file operations from memory to disk
		if err := destFile.Sync(); err != nil {
			destFile.Close()
			return fmt.Errorf("failed to sync destination: %w", err)
		}

		// Close destination and check for errors
		if err := destFile.Close(); err != nil {
			return fmt.Errorf("failed to close destination: %w", err)
		}

	return nil
}


func copyAllFiles(srcPath string, destPath string) (bool, error) {

	// open source file
	srcFile, err := os.Open(srcPath)
	if err!=nil{
		return false, fmt.Errorf("failed to open source file: %w", err)
	}

	res, err := hash.ProcessFileHashing(srcFile.Name(), destPath)
	if err != nil{
		switch{
		case errors.Is(err, ErrCompute):
			return false, fmt.Errorf("Computation Error %w", ErrCompute)
		case errors.Is(err, ErrFile):
        	return false, fmt.Errorf("File Exist Error %w", ErrFile)
		case errors.Is(err, ErrVerify):
        	return false, fmt.Errorf("Verification Error %w", ErrVerify)
		default:
			return false, fmt.Errorf("Unknown error")
		}
	}

	switch res{
		case 2:
			err := hashCopyFile(srcFile, srcPath, destPath)
			return false, err
		case 4:
			return true, nil
	}

	return true, nil

}


func copyEachFile(srcDir string, destDir string, filesToCopy []string) (int, error) {
	var firstErr error
	var mu sync.Mutex
	var wg sync.WaitGroup
	var srcPath string

	st := time.Now()
	cnt := 0

	copyChannel := make(chan copyResult)
	semaphores := make(chan struct{}, 5)

	for _, file := range filesToCopy{
		wg.Add(1)
		
		srcPath := filepath.Join(srcDir, file)
		destPath := filepath.Join(destDir, file)
		
		go func(srcPath string, destPath string){
			defer wg.Done()
			semaphores <- struct{}{}
			defer func ()  { <-semaphores }()
			isHashed, err := copyAllFiles(srcPath, destPath)
			fmt.Println("sending:", filepath.Base(srcPath))
			copyChannel <- copyResult{isHashed, err}
		}(srcPath, destPath)

	}
	
	go func ()  {
		wg.Wait()
		fmt.Println("closing channel")
		close(copyChannel)
	}()

	// collecting result after all goroutines are spwned

	for res := range copyChannel{
		mu.Lock()
		 if res.Err != nil && firstErr == nil {
			firstErr = res.Err
		}
		if res.IsHashed{
			fmt.Printf("%v have Same hashed value so skipping copying\n", filepath.Base(srcPath))
		} else{
			fmt.Println("Copying ", filepath.Base(srcPath))
			if cnt==1{
				fmt.Printf("%v file is copied till now \n", cnt)
			} else{
				fmt.Printf("%v files are copied till now \n", cnt)
			}
			cnt++
		}
		mu.Unlock()
	}
	
	if firstErr != nil {
		return cnt, fmt.Errorf("Error while copying files %w", firstErr)
	}

	
	fmt.Println("all files copying done in: ", time.Since(st).Round(100*time.Millisecond))
	
	return cnt, nil
}


func CopyFunc(srcDir string, destDir string, filesToCopy []string) (int, error){
	cnt, err := copyEachFile(srcDir, destDir, filesToCopy)
	if err!=nil{
		fmt.Println("Error in hashig in copyfunc")
		return 1, fmt.Errorf("Error while copying files %w", err)
	}
	if cnt>0{
		fmt.Println("All Files Copied", cnt)
	}

	return cnt, nil
}
