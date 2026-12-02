
#ifndef DATA_WRITE_H
#define DATA_WRITE_H
#include "struct.h"
#include "define.h"
#include "messageQueue.h"
#include "readCache.h"
#include <vector>
#include <map>
#include <sstream>
#include <mutex>
#include "lz4.h"
extern "C"
{
#include "./xdelta3.h"
}
using namespace std;

// static int curContainerIdGlobal = 0;

class dataWrite
{
private:
    int chunkNum = 0;
    int containerSize = 0;
    string filename;
    uint64_t loadContainerTimes = 0;
    uint64_t cacheHitTimes = 0;

    std::mutex mtx; // 互斥锁

    // unordered_map<string, int> FPindex; //(fp,chunkid)
    //  unordered_map<uint32_t, vector<int>> ObjectIndex;
    // unordered_map<string, vector<int>> ObjectIndex;
    vector<Chunk_t> recipelist;

    unordered_map<string, vector<Recipe_Header_t>> RecipeMap_header;
    // unordered_map<string, vector<int>> *SFindex;
    //  static Container_t curContainer;
    ReadCache *containerCache;
    std::chrono::duration<double> readIOTime;
    std::chrono::duration<double> writeIOTime;
    std::chrono::duration<double> UpdateCacheTime;
    std::chrono::duration<double> readCacheTime;
    std::chrono::time_point<std::chrono::high_resolution_clock> startTime, endTime;
    std::chrono::time_point<std::chrono::high_resolution_clock> startTime2, endTime2;

    int Next_Chunk_Type = FILE_HEADER;
    int localType = FILE_HEADER;
    uint8_t *MultiHeaderBuffer;
    uint64_t MultiHeaderChunkSize = 0;
    uint64_t MultiHeaderOffset = 0;
    size_t localOffset = 0;
    uint64_t Next_Chunk_Size = 0;
    uint64_t Big_Chunk_Allowance = 0; // CutPointTar
    uint64_t Big_Chunk_Last_Size = 0; // CutPointTar
    uint64_t Big_Chunk_Size = 0;      // CutPointTarFast
    uint64_t Big_Chunk_Offset = 0;    // CutPointTarFast
    uint32_t minChunkSize = 4096;
    uint32_t avgChunkSize = 8192;
    uint32_t maxChunkSize = 16384;
    uint32_t normalSize;
    uint32_t bits;
    uint32_t maskS;
    uint32_t maskL;
    uint8_t *lz4SafeChunkBuffer;
    uint8_t *CombinedBuffer;
    // Encoded payloads belonging to the group currently being assembled by
    // Design3.  They are visible to tree search before one batch commit.
    unordered_map<uint64_t, vector<uint8_t>> stagedChunkPayloads;
    // During an incremental offline pass, historical metadata is installed
    // up front so tree links can be followed before its group is rewritten.
    // Payloads still come from the preceding generation until materialized
    // into this generation's containers.
    dataWrite *previousGenerationSource_ = nullptr;
    uint64_t previousGenerationBoundary_ = 0;
    vector<uint8_t> previousGenerationMaterialized_;

public:
    int containerNum = 0;
    Container_t curContainer;
    uint64_t curOffset = 0;
    string containerName = "./Containers/";
    unordered_map<string, vector<Recipe_t>> RecipeMap;
    void setContainerPath(string path)
    {
        containerName = path;
    }
    void SetPreviousGenerationSource(dataWrite *source, uint64_t boundary);
    // Reuse an existing generation in place: historical payloads remain in
    // its containers and only newly produced chunks are appended.
    void ReusePreviousGeneration(dataWrite *source, uint64_t boundary);
    void SetFilename(string name);
    vector<Chunk_t> chunklist;
    vector<size_t> versionEndPoints;
    void writing();
    MessageQueue<Chunk_t> *recieveQueue;
    void SetInputMQ(MessageQueue<Chunk_t> *mq)
    {
        if (mq == nullptr)
        {
            // 处理错误或返回
            std::cerr << "Error: mq is nullptr in SetInputMQ\n";
            return;
        }
        recieveQueue = mq;
    }
    MessageQueue<Container_t> *MQ;
    bool Chunk_Insert(Chunk_t chunk);
    bool Chunk_Insert(Chunk_t chunk, uint8_t *lz4Buffer);
    bool Stage_Chunk(Chunk_t chunk, const uint8_t *payload);
    bool Commit_Staged_Chunks(const vector<uint64_t> &chunkIDs);
    bool Append_Replacement_Chunk(Chunk_t replacement, const uint8_t *payload);
    int Get_Chunk_Num();
    int Get_Container_Num(Chunk_t chunk);
    Chunk_t Get_Chunk_Info(int id);
    // Return the bytes exactly as stored in a container.  Unlike
    // Get_Chunk_Info(), this does not LZ4-decompress base chunks.
    Chunk_t Get_Chunk_Stored_Info(int id);

    bool Recipe_Insert(uint64_t chunkID);
    bool Recipe_Header_Insert(uint64_t chunkID);
    bool PrintChunkLiveness(const dataWrite &activeStorage,
                            const vector<string> &backupNames, size_t backupCount,
                            const vector<size_t> &keepCounts, std::ostream &out) const;
    void restoreFile(string fileName);
    void restoreHeaderFile(string fileName);
    void MTar2Tar(string fileName);

    void Save_to_File(string methodname);
    void Save_to_File_unique(string methodname);
    void Save_to_File_Chunking(string methodname);
    void writeContainers();
    void ProcessLastContainer();
    void PrintBinaryArray(const uint8_t *buffer, size_t buffer_size);
    bool isLz4(int id);
    bool isDuplicate(int id);
    uint8_t *xd3_decode(const uint8_t *in, size_t in_size, const uint8_t *ref, size_t ref_size, size_t *res_size);
    uint32_t CutPointTarFast(const uint8_t *src, const uint32_t len);
    uint32_t CutPointFastCDC(const uint8_t *src, const uint32_t len);
    uint32_t CalNormalSize(const uint32_t min, const uint32_t av, const uint32_t max);
    inline uint32_t DivCeil(uint32_t a, uint32_t b);
    uint32_t GenerateFastCDCMask(uint32_t bits);
    inline uint32_t CompareLimit(uint32_t input, uint32_t lower, uint32_t upper);
    Chunk_t xd3_recursive_restore_offline_time(uint64_t BasechunkId);
    Chunk_t Get_Chunk_MetaInfo(int id);
    void PrintMetrics();
    static void chunkprint(const Chunk_t chunk);
    dataWrite();
    ~dataWrite();

    uint64_t prevContainerID = -1;
    int single = 0;
    int multi = 0;

    uint64_t logicalReadBytes = 0;
    uint64_t physicalReadBytes = 0;
    void ClearContainerCache();


    std::chrono::duration<double> restoreIOTime;
    std::chrono::duration<double> restoreDecodeTime;
    int restoreDecodeCount = 0;
    int restoreChunkNum = 0;
    // Optional per-backup histogram: number of base chunks required to
    // reconstruct each requested delta chunk.
    bool trackRestoreDependencyDepth = false;
    std::map<uint64_t, uint64_t> restoreDependencyBaseCountHistogram;
    uint64_t restoreDeltaChunkCount = 0;
};

#endif
