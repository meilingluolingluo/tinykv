package server

import (
	"context"

	"github.com/pingcap-incubator/tinykv/kv/storage"
	"github.com/pingcap-incubator/tinykv/proto/pkg/kvrpcpb"
)

// The functions below are Server's Raw API. (implements TinyKvServer).
// Some helper methods can be found in sever.go in the current directory

// RawGet return the corresponding Get response based on RawGetRequest's CF and Key fields
func (server *Server) RawGet(_ context.Context, req *kvrpcpb.RawGetRequest) (*kvrpcpb.RawGetResponse, error) {
	// Your Code Here (1).
	reader, err := server.storage.Reader(req.GetContext())
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	value, err := reader.GetCF(req.GetCf(), req.GetKey())
	if err != nil {
		return &kvrpcpb.RawGetResponse{
			RegionError: nil,
			Error:       err.Error(),
			Value:       nil,
			NotFound:    true,
		}, nil
	}
	return &kvrpcpb.RawGetResponse{
		RegionError: nil,
		Error:       "",
		Value:       value,
		NotFound:    value == nil,
	}, nil
}

// RawPut puts the target data into storage and returns the corresponding response
func (server *Server) RawPut(_ context.Context, req *kvrpcpb.RawPutRequest) (*kvrpcpb.RawPutResponse, error) {
	// Your Code Here (1).
	// Hint: Consider using Storage.Modify to store data to be modified
	//return nil, nil
	err := server.storage.Write(req.GetContext(), []storage.Modify{
		{
			Data: storage.Put{
				Cf:    req.GetCf(),
				Key:   req.GetKey(),
				Value: req.GetValue(),
			},
		},
	})
	if err != nil {
		return &kvrpcpb.RawPutResponse{
			RegionError: nil,
			Error:       err.Error(),
		}, nil
	}
	return &kvrpcpb.RawPutResponse{
		RegionError: nil,
		Error:       "",
	}, nil
}

// RawDelete delete the target data from storage and returns the corresponding response
func (server *Server) RawDelete(_ context.Context, req *kvrpcpb.RawDeleteRequest) (*kvrpcpb.RawDeleteResponse, error) {
	// Your Code Here (1).
	// Hint: Consider using Storage.Modify to store data to be deleted
	//return nil, nil
	err := server.storage.Write(req.GetContext(), []storage.Modify{
		{
			Data: storage.Delete{
				Cf:  req.GetCf(),
				Key: req.GetKey(),
			},
		},
	})
	if err != nil {
		return &kvrpcpb.RawDeleteResponse{
			RegionError: nil,
			Error:       err.Error(),
		}, nil
	}
	return &kvrpcpb.RawDeleteResponse{
		RegionError: nil,
		Error:       "",
	}, nil
}

// RawScan scan the data starting from the start key up to limit. and return the corresponding result
func (server *Server) RawScan(_ context.Context, req *kvrpcpb.RawScanRequest) (*kvrpcpb.RawScanResponse, error) {
	// Your Code Here (1).
	// Hint: Consider using reader.IterCF
	//return nil, nil
	reader, err := server.storage.Reader(req.GetContext())
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	iter := reader.IterCF(req.GetCf())
	defer iter.Close()
	iter.Seek(req.GetStartKey())
	raw_scan_response := &kvrpcpb.RawScanResponse{
		RegionError: nil,
		Error:       "",
		Kvs:         nil,
	}
	limit := req.GetLimit()
	for iter.Valid() && limit > 0 {
		limit--
		value, err := iter.Item().Value()
		if err != nil {
			return nil, err
		}
		raw_scan_response.Kvs = append(raw_scan_response.Kvs, &kvrpcpb.KvPair{
			Key:   iter.Item().Key(),
			Value: value,
		})
		iter.Next()
	}
	return raw_scan_response, nil
}
