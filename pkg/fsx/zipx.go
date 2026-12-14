package fsx

import (
	"archive/zip"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banexg/errs"
)

type FuncReadZipItem func(inPath string, fid int, file *zip.File, arg interface{}) *errs.Error

/*
FindPathNames
Finds all file paths of the specified type for a given path

An array of paths is returned, with the first being the parent directory followed by the relative child paths
查找给定路径所有指定类型的文件路径

返回路径数组，第一个是父目录，后续是相对子路径
*/
func FindPathNames(inPath, suffix string) ([]string, *errs.Error) {
	inPath = filepath.Clean(inPath)
	info, err_ := os.Stat(inPath)
	if err_ != nil {
		return nil, errs.New(errs.CodeIOReadFail, err_)
	}
	var result []string
	if info.IsDir() {
		result = append(result, inPath)
		err_ = filepath.WalkDir(inPath, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			name := d.Name()
			if strings.HasSuffix(name, suffix) {
				path = filepath.Clean(path)
				subName := strings.Replace(path, inPath, "", -1)
				result = append(result, subName[1:])
			}
			return nil
		})
		if err_ != nil {
			return nil, errs.New(errs.CodeIOReadFail, err_)
		}
	} else if strings.HasSuffix(inPath, suffix) {
		result = append(result, filepath.Dir(inPath), info.Name())
	}
	return result, nil
}

// ReadZipCSVs arg is for handle
func ReadZipCSVs(inPath string, pBar *cliui.PrgBar, handle FuncReadZipItem, arg interface{}) *errs.Error {
	r, err := zip.OpenReader(inPath)
	if err != nil {
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return errs.New(errs.CodeIOReadFail, err)
	}
	defer r.Close()
	var bar *cliui.PrgBarJob
	if pBar != nil {
		bar = pBar.NewJob(len(r.File))
		defer bar.Done()
	}
	for i, f := range r.File {
		if bar != nil {
			bar.Add(1)
		}
		if f.FileInfo().IsDir() || !strings.HasSuffix(f.Name, ".csv") {
			continue
		}
		err2 := handle(inPath, i, f, arg)
		if err2 != nil {
			return err2
		}
	}
	return nil
}
