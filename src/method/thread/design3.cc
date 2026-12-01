#include "../../../include/Thread/design3.h"
#include <cmath>
#include <cstdint>
#include <fstream>
#include <algorithm>

namespace
{
constexpr double kAdaptiveThresholdA = 64.0;

int ComputeChunkDepth(const std::vector<Chunk_t> &chunklist, int chunkId)
{
    int depth = 0;
    while (chunkId >= 0)
    {
        depth++;
        chunkId = chunklist[chunkId].basechunkID;
    }
    return depth;
}

double ComputeTreeInsertThreshold(const std::vector<Chunk_t> &chunklist, int baseChunkId)
{
    const int newNodeDepth = ComputeChunkDepth(chunklist, baseChunkId) + 1;
    if (newNodeDepth <= 1)
    {
        return 0.0;
    }
    return kAdaptiveThresholdA * std::log(static_cast<double>(newNodeDepth));
}
} // namespace

Design3::Design3(bool randomCandidateSelection, bool fixedLosslessRootSearch)
// : chunkCache(1024) // 在构造函数初始化列表中初始化缓存容量
{
    randomCandidateSelection_ = randomCandidateSelection;
    fixedLosslessRootSearch_ = fixedLosslessRootSearch;
    // cout << " Chunk_t is " << sizeof(Chunk_t) << " Chunk_t_ori is " << sizeof(Chunk_t_odess) << " <super_feature_t, unordered_set<string>> is " << sizeof(super_feature_t);
    lz4ChunkBuffer = (uint8_t *)malloc(CONTAINER_MAX_SIZE * sizeof(uint8_t));
    mdCtx = EVP_MD_CTX_new();
    hashBuf = (uint8_t *)malloc(CHUNK_HASH_SIZE * sizeof(uint8_t));
    deltaMaxChunkBuffer = (uint8_t *)malloc(2 * CONTAINER_MAX_SIZE * sizeof(uint8_t));
    SFindex = new unordered_map<string, vector<int>>[FINESSE_SF_NUM];
    tmpDeltaBuffer = (uint8_t *)malloc(CONTAINER_MAX_SIZE * sizeof(uint8_t));
    MinBaseBuffer = (uint8_t *)malloc(CONTAINER_MAX_SIZE * sizeof(uint8_t));
    if (randomCandidateSelection_)
        LoadTrialBudget();
    //     bro_basechunk_ptr_cache = (uint8_t *)malloc(MAX_CHUNK_SIZE * sizeof(uint8_t));
    //     chi_basechunk_ptr_cache = (uint8_t *)malloc(MAX_CHUNK_SIZE * sizeof(uint8_t));
    //     basechunk_ptr_cache = (uint8_t *)malloc(MAX_CHUNK_SIZE * sizeof(uint8_t));
}

Design3::~Design3()
{
    free(lz4ChunkBuffer);
    free(deltaMaxChunkBuffer);
    EVP_MD_CTX_free(mdCtx);
    free(hashBuf);
    free(tmpDeltaBuffer);
    free(MinBaseBuffer);
    if (rootChunkMap != nullptr)
    {
        delete rootChunkMap;
    }
}

// 线程安全队列
template <typename T>
class ThreadSafeQueue
{
public:
    void push(const T &value)
    {
        std::lock_guard<std::mutex> lk(m_);
        q_.push(value);
        cv_.notify_one();
    }
    bool pop(T &value)
    {
        std::unique_lock<std::mutex> lk(m_);
        cv_.wait(lk, [this]
                 { return !q_.empty() || finished_; });
        if (q_.empty())
            return false;
        value = std::move(q_.front());
        q_.pop();
        return true;
    }
    void set_finished()
    {
        std::lock_guard<std::mutex> lk(m_);
        finished_ = true;
        cv_.notify_all();
    }

private:
    std::queue<T> q_;
    std::mutex m_;
    std::condition_variable cv_;
    bool finished_ = false;
};

// 用于线程间传递的结构体
struct RestoredChunk3
{
    uint64_t rootId;
    uint64_t cid;
    Chunk_t tmpChunk;
    uint64_t initialRootId;
    bool endOfGroup = false;
    bool preserveCompressed = false;
};

void Design3::ProcessTrace()
{
    using namespace std;
    using namespace std::chrono;

    ThreadSafeQueue<RestoredChunk3> chunkQueue;

    std::map<uint64_t, const std::vector<uint64_t> &> sortedRootChunkMap;
    for (const auto &pair : *rootChunkMap)
    {
        sortedRootChunkMap.insert(pair);
        logicalRootMap[pair.first] = pair.first;
    }

    // A root that appears in another entry's value is nested under that
    // entry. This relation is independent of the actual compression base.
    std::unordered_map<uint64_t, uint64_t> parentEntryRoot;
    for (const auto &[entryRoot, chunkIds] : *rootChunkMap)
    {
        for (uint64_t cid : chunkIds)
        {
            if (cid != entryRoot)
                parentEntryRoot[cid] = entryRoot;
        }
    }

    // 恢复线程
    std::thread restoreThread([&]()
                              {
        std::set<uint64_t> processed;
        // 递归处理一棵树（先主根整棵树，再递归处理所有子根树）
        std::function<void(uint64_t)> process_tree = [&](uint64_t rootId) {
            auto it = sortedRootChunkMap.find(rootId);
            if (it == sortedRootChunkMap.end() || processed.count(rootId)) return;
            const std::vector<uint64_t>& chunkIds = it->second;
            if (chunkIds.empty()) return;

            // logicalRootMap[rootId] = rootId;
            processed.insert(rootId);

            // 记录本树下的子根
            std::vector<uint64_t> subRoots;

            // 广度优先遍历本树
            struct QueueItem {
                std::vector<uint64_t>::const_iterator iter;
                std::vector<uint64_t>::const_iterator end;
                uint64_t initialRootId;
            };
            std::queue<QueueItem> bfsQueue;
            bfsQueue.push({chunkIds.begin(), chunkIds.end(), rootId});

            while (!bfsQueue.empty())
            {
                QueueItem item = bfsQueue.front();
                bfsQueue.pop();

                if (item.iter == item.end)
                    continue;

                uint64_t cid = *item.iter;
                auto nextIter = item.iter;
                ++nextIter;
                if (nextIter != item.end) {
                    bfsQueue.push({nextIter, item.end, item.initialRootId});
                }

                // A group can contain a child entry whose root is an old
                // chunk.  In an append-only batch that old chunk itself does
                // not need to be materialized, but its child entry can still
                // contain newly arrived chunks.  Discover the child entry
                // before skipping the old payload.
                auto subRootIt = sortedRootChunkMap.find(cid);
                if (subRootIt != sortedRootChunkMap.end() && cid != subRootIt->second[0])
                    subRoots.push_back(cid);

                // Intermediate append-only batches retain old payloads in
                // place.  They only materialize and compress new chunks.
                if (appendOnly_ && cid < previousOfflineChunkBoundary_)
                    continue;

                auto startRestoreChunk = high_resolution_clock::now();
                dataWrite *sourceDataWrite = dataWrite_;
                if (previousOfflineDataWrite_ != nullptr && cid < previousOfflineChunkBoundary_)
                {
                    sourceDataWrite = previousOfflineDataWrite_;
                }

                const bool preserveCompressed = sourceDataWrite == previousOfflineDataWrite_;
                Chunk_t tmpChunk = sourceDataWrite->Get_Chunk_MetaInfo(cid);
                if (preserveCompressed)
                {
                    // Historical chunks keep both their encoded bytes and
                    // their output-tree links.  They are copied verbatim to
                    // this generation and never participate in re-search.
                    const auto reorderReadStart = high_resolution_clock::now();
                    tmpChunk = sourceDataWrite->Get_Chunk_Stored_Info(cid);
                    const auto reorderReadEnd = high_resolution_clock::now();
                    ReorderReadTime += reorderReadEnd - reorderReadStart;
                }
                else
                {
                    // Online chunks are raw.  Their destination-tree links
                    // are built only if they are newly compressed this batch.
                    tmpChunk.FirstChildID = -1;
                    tmpChunk.FirstBroID = -1;
                    tmpChunk.BeforeFit = -1;
                    tmpChunk.HitCount = 0;
                    Chunk_t rawChunk = sourceDataWrite->Get_Chunk_Info(cid);
                    tmpChunk.chunkPtr = (uint8_t *)malloc(tmpChunk.chunkSize);
                    memcpy(tmpChunk.chunkPtr, rawChunk.chunkPtr, tmpChunk.chunkSize);
                    tmpChunk.loadFromDisk = true;
                    if (rawChunk.loadFromDisk)
                        free(rawChunk.chunkPtr);
                }
                auto endRestoreChunk = high_resolution_clock::now();
                RestoreChunkTime += endRestoreChunk - startRestoreChunk;

                // uint64_t basechunkid = logicalRootMap[item.initialRootId];
                // if (cid == rootId)
                //     basechunkid = -1;

                // 放入队列，交给处理线程
                chunkQueue.push(RestoredChunk3{rootId, cid, tmpChunk,
                                                item.initialRootId,
                                                nextIter == item.end,
                                                preserveCompressed});
            }

            // 主树处理完后，递归处理所有子根
            for (uint64_t subRoot : subRoots) {
                process_tree(subRoot);
            }
        };

        // 只对主根调用递归
        for (const auto &pair : sortedRootChunkMap)
        {
            uint64_t rootId = pair.first;
            const std::vector<uint64_t> &chunkIds = pair.second;
            if (chunkIds.empty() || rootId != chunkIds[0])
                continue;
            process_tree(rootId);
        }
        chunkQueue.set_finished(); });

    // 处理线程
    std::thread processThread([&]()
                              {
        RestoredChunk3 incoming;
        vector<RestoredChunk3> groupChunks;
        std::unordered_set<uint64_t> materializedChunkIds;
        std::unordered_map<uint64_t, uint64_t> losslessEntryRootCache;
        auto findLosslessEntryRoot = [&](uint64_t initialRootId) -> uint64_t {
            auto cached = losslessEntryRootCache.find(initialRootId);
            if (cached != losslessEntryRootCache.end())
                return cached->second;

            std::unordered_set<uint64_t> visited;
            uint64_t candidate = initialRootId;
            while (visited.insert(candidate).second)
            {
                const Chunk_t *meta = nullptr;
                Chunk_t metaCopy{};
                if (candidate < previousOfflineChunkBoundary_ &&
                    previousOfflineDataWrite_ != nullptr)
                {
                    metaCopy = previousOfflineDataWrite_->Get_Chunk_MetaInfo(candidate);
                    meta = &metaCopy;
                }
                else if (materializedChunkIds.count(candidate) != 0)
                {
                    metaCopy = offline_dataWrite_->Get_Chunk_MetaInfo(candidate);
                    meta = &metaCopy;
                }

                if (meta != nullptr && meta->basechunkID < 0)
                {
                    losslessEntryRootCache[initialRootId] = candidate;
                    return candidate;
                }

                auto parent = parentEntryRoot.find(candidate);
                if (parent == parentEntryRoot.end())
                {
                    losslessEntryRootCache[initialRootId] = static_cast<uint64_t>(-1);
                    return static_cast<uint64_t>(-1);
                }
                candidate = parent->second;
            }
            losslessEntryRootCache[initialRootId] = static_cast<uint64_t>(-1);
            return static_cast<uint64_t>(-1);
        };
        while (chunkQueue.pop(incoming))
        {
            groupChunks.push_back(std::move(incoming));
            if (!groupChunks.back().endOfGroup)
                continue;

            vector<uint64_t> stagedChunkIDs;
            stagedChunkIDs.reserve(groupChunks.size());

            // Materialize the historical part of this group first.  Its
            // compression tree is now immediately available for new chunks
            // in the same group to search as base candidates.
            for (RestoredChunk3 &item : groupChunks)
            {
                if (!item.preserveCompressed)
                    continue;
                const auto reorderStageStart = high_resolution_clock::now();
                if (!offline_dataWrite_->Stage_Chunk(item.tmpChunk, item.tmpChunk.chunkPtr))
                {
                    cerr << "failed to stage preserved Design3 chunk" << endl;
                    return;
                }
                ReorderStageTime += high_resolution_clock::now() - reorderStageStart;
                stagedChunkIDs.push_back(item.tmpChunk.chunkID);
                materializedChunkIds.insert(item.tmpChunk.chunkID);
                ReorderedChunkNum++;
                ReorderedStoredSize += item.tmpChunk.deltaFlag == NO_LZ4
                    ? item.tmpChunk.chunkSize
                    : item.tmpChunk.saveSize;
                if (item.tmpChunk.deltaFlag == DELTA)
                    StatsDelta(item.tmpChunk);
                else
                {
                    basechunkNum++;
                    basechunkSize += item.tmpChunk.saveSize;
                }
                uniquechunkNum++;
                uniquechunkSize += item.tmpChunk.saveSize;
                logicalchunkNum++;
                logicalchunkSize += item.tmpChunk.chunkSize;
            }
            if (!stagedChunkIDs.empty())
            {
                const auto reorderWriteStart = high_resolution_clock::now();
                const bool committed = offline_dataWrite_->Commit_Staged_Chunks(stagedChunkIDs);
                ReorderWriteTime += high_resolution_clock::now() - reorderWriteStart;
                if (!committed)
                {
                    cerr << "failed to commit preserved Design3 group chunks" << endl;
                    return;
                }
            }
            stagedChunkIDs.clear();

            for (RestoredChunk3 &item : groupChunks)
            {
            if (item.preserveCompressed)
                continue;
            uint64_t rootId = item.rootId;
            uint64_t cid = item.cid;
            uint64_t basechunkid = fixedLosslessRootSearch_
                ? findLosslessEntryRoot(item.initialRootId)
                : logicalRootMap[item.initialRootId];
            if (cid == rootId)
                    basechunkid = -1;
            Chunk_t &tmpChunk = item.tmpChunk;

            if (basechunkid != -1)
            {
                auto RestoreBasechunk = CutGreedy(basechunkid, tmpChunk);
                uint8_t *deltachunk = xd3_encode(tmpChunk.chunkPtr, tmpChunk.chunkSize, RestoreBasechunk.chunkPtr, RestoreBasechunk.chunkSize, &tmpChunk.saveSize, deltaMaxChunkBuffer);

                if (RestoreBasechunk.loadFromDisk)
                    free(RestoreBasechunk.chunkPtr);

                if (tmpChunk.saveSize > tmpChunk.chunkSize || tmpChunk.saveSize <= 0 || RestoreBasechunk.chunkSize == 0)
                {
                    int tmpChunkLz4CompressSize = LZ4_compress_fast((char *)tmpChunk.chunkPtr, (char *)lz4ChunkBuffer, tmpChunk.chunkSize, tmpChunk.chunkSize, 3);
                    if (tmpChunkLz4CompressSize > 0)
                    {
                        tmpChunk.deltaFlag = NO_DELTA;
                        tmpChunk.saveSize = tmpChunkLz4CompressSize;
                    }
                    else
                    {
                        tmpChunk.deltaFlag = NO_LZ4;
                        tmpChunk.saveSize = tmpChunk.chunkSize;
                    }
                    tmpChunk.basechunkID = -1;

                    basechunkNum++;
                    basechunkSize += tmpChunk.saveSize;
                    free(deltachunk);

                    const uint8_t *payload = tmpChunk.deltaFlag == NO_LZ4
                        ? tmpChunk.chunkPtr : lz4ChunkBuffer;
                    offline_dataWrite_->Stage_Chunk(tmpChunk, payload);
                    stagedChunkIDs.push_back(tmpChunk.chunkID);
                    materializedChunkIds.insert(tmpChunk.chunkID);
                }
                else
                {
                    tmpChunk.deltaFlag = DELTA;
                    tmpChunk.basechunkID = RestoreBasechunk.chunkID;

                    const double treeInsertThreshold =
                        ComputeTreeInsertThreshold(offline_dataWrite_->chunklist, tmpChunk.basechunkID);
                    if (static_cast<double>(tmpChunk.saveSize) >= treeInsertThreshold)
                    {
                        if (offline_dataWrite_->chunklist[tmpChunk.basechunkID].FirstChildID < 0)
                        {
                            offline_dataWrite_->chunklist[tmpChunk.basechunkID].FirstChildID = tmpChunk.chunkID;
                        }
                        else
                        {
                            int broID = offline_dataWrite_->chunklist[tmpChunk.basechunkID].FirstChildID;
                            while (offline_dataWrite_->chunklist[broID].FirstBroID >= 0)
                                broID = offline_dataWrite_->chunklist[broID].FirstBroID;
                            offline_dataWrite_->chunklist[broID].FirstBroID = tmpChunk.chunkID;
                        }
                    }

                    memcpy(tmpChunk.chunkPtr, deltachunk, tmpChunk.saveSize);
                    StatsDelta(tmpChunk);
                    free(deltachunk);

                    offline_dataWrite_->Stage_Chunk(tmpChunk, tmpChunk.chunkPtr);
                    stagedChunkIDs.push_back(tmpChunk.chunkID);
                    materializedChunkIds.insert(tmpChunk.chunkID);
                }
            }
            else
            {
                int tmpChunkLz4CompressSize = LZ4_compress_fast((char *)tmpChunk.chunkPtr, (char *)lz4ChunkBuffer, tmpChunk.chunkSize, tmpChunk.chunkSize, 3);
                if (tmpChunkLz4CompressSize > 0)
                {
                    tmpChunk.deltaFlag = NO_DELTA;
                    tmpChunk.saveSize = tmpChunkLz4CompressSize;
                }
                else
                {
                    tmpChunk.deltaFlag = NO_LZ4;
                    tmpChunk.saveSize = tmpChunk.chunkSize;
                }
                tmpChunk.basechunkID = -1;

                basechunkNum++;
                basechunkSize += tmpChunk.saveSize;

                const uint8_t *payload = tmpChunk.deltaFlag == NO_LZ4
                    ? tmpChunk.chunkPtr : lz4ChunkBuffer;
                offline_dataWrite_->Stage_Chunk(tmpChunk, payload);
                stagedChunkIDs.push_back(tmpChunk.chunkID);
                materializedChunkIds.insert(tmpChunk.chunkID);
            }

            // The entry root is deliberately stored losslessly.  The initial
            // root lookup above happens before this chunk is staged, so it can
            // temporarily cache "not found".  Replace that result now that
            // the root's staged payload and metadata are available; following
            // chunks in this entry can then use it as their lossless base.
            if (fixedLosslessRootSearch_ && cid == rootId &&
                materializedChunkIds.count(cid) != 0)
            {
                losslessEntryRootCache[item.initialRootId] = cid;
            }

            uniquechunkNum++;
            uniquechunkSize += tmpChunk.saveSize;
            logicalchunkNum++;
            logicalchunkSize += tmpChunk.chunkSize;
            }
            if (!offline_dataWrite_->Commit_Staged_Chunks(stagedChunkIDs))
            {
                cerr << "failed to commit Design3 group" << endl;
                return;
            }
            groupChunks.clear();
        } });

    restoreThread.join();
    processThread.join();

    if (!randomCandidateSelection_ && !fixedLosslessRootSearch_)
    {
        WriteTrialBudget();
        uint64_t totalTrials = 0;
        for (const auto &[chunkID, trials] : trialBudget_)
            totalTrials += trials;
        cout << "Design3 selection xdelta trials: " << totalTrials << endl;
    }
    else if (randomCandidateSelection_)
    {
        cout << "Design3-Random selection xdelta trials: " << randomTrialCount_ << endl;
    }
    else
    {
        uint64_t totalTrials = 0;
        for (const auto &[chunkID, trials] : trialBudget_)
            totalTrials += trials;
        cout << "Design3-A selection xdelta trials: " << totalTrials << endl;
    }

    cout << "lru cache hit rate: " << (double)cacheHitCount / (double)cacheAccessCount << " cacheHitCount " << cacheHitCount << " cacheAccessCount " << cacheAccessCount << endl;
    return;
}

uint8_t *Design3::xd3_encode_buffer(const uint8_t *targetChunkbuffer, size_t targetChunkbuffer_size, const uint8_t *baseChunkBuffer, size_t baseChunkBuffer_size, size_t *deltaChunkBuffer_size, uint8_t *tmpbuffer)
{
    SetTime(startMiEncode);
    size_t deltachunkSize;
    int ret = xd3_encode_memory(targetChunkbuffer, targetChunkbuffer_size, baseChunkBuffer, baseChunkBuffer_size, tmpbuffer, &deltachunkSize, CONTAINER_MAX_SIZE * 2, 0);
    if (ret != 0)
    {
        cout << "delta error" << endl;
        const char *errMsg = xd3_strerror(ret);
        cout << errMsg << endl;
    }
    if (deltachunkSize <= 0)
        *deltaChunkBuffer_size = INT_MAX;
    else
        *deltaChunkBuffer_size = deltachunkSize;
    memcpy(tmpDeltaBuffer, tmpbuffer, deltachunkSize);
    SetTime(endMiEncode);
    SetTime(startMiEncode, endMiEncode, EncodeTime);
    return tmpDeltaBuffer;
}

void Design3::StatsHit(uint64_t FatherID, uint64_t HitID, uint64_t BasechunkID)
{
    if (offline_dataWrite_->chunklist[FatherID].BeforeFit == HitID)
    {
        offline_dataWrite_->chunklist[FatherID].HitCount++;
    }
    else
    {
        offline_dataWrite_->chunklist[FatherID].BeforeFit = HitID;
        offline_dataWrite_->chunklist[FatherID].HitCount = 1;
    }
    if (!fixedLosslessRootSearch_ &&
        offline_dataWrite_->chunklist[FatherID].HitCount > 4)
    {
        if (BasechunkID == FatherID)
            logicalRootMap[BasechunkID] = HitID;
    }
}

Chunk_t Design3::CutGreedy(uint64_t BasechunkId, const Chunk_t Targetchunk)
{
    if (randomCandidateSelection_)
    {
        const auto budgetIt = trialBudget_.find(Targetchunk.chunkID);
        if (budgetIt == trialBudget_.end())
        {
            cerr << "missing Design3 trial budget for chunk " << Targetchunk.chunkID << endl;
            return CutRandom(BasechunkId, Targetchunk, 1);
        }
        return CutRandom(BasechunkId, Targetchunk, budgetIt->second);
    }

    SetTime(startMiDelta);
    Chunk_t resultchunk;
    size_t basechunk_size = 0;

    auto reconstructionStart = std::chrono::steady_clock::now();
    cacheAccessCount++;
    size_t cachedSize = 0;
    Chunk_t basechunk = offline_dataWrite_->Get_Chunk_MetaInfo(BasechunkId);
    if (uint8_t *cachedPtr = chunkCache_.tryGet(BasechunkId, cachedSize); cachedPtr != nullptr)
    {
        cacheHitCount++;
        basechunk.chunkPtr = cachedPtr;
        // memcpy(basechunk.chunkPtr, cachedData.data(), basechunk.chunkSize);
        basechunk.loadFromDisk = false;
    }
    else
    {
        if (basechunk.basechunkID < 0)
        {
            basechunk = offline_dataWrite_->Get_Chunk_Info(BasechunkId);
        }
        else
        {
            basechunk = xd3_recursive_restore_offline_time(BasechunkId);
        }
        if (basechunk.chunkPtr != nullptr)
        {
            // std::vector<uint8_t> dataToCache(basechunk.chunkPtr, basechunk.chunkPtr + basechunk.chunkSize);
            chunkCache_.insert(BasechunkId, basechunk.chunkPtr, basechunk.chunkSize);
        }
    }

    CandidateBaseReconstructionTime += std::chrono::steady_clock::now() - reconstructionStart;
    if (basechunk.FirstChildID < 0) // if only one layer
    {
        trialBudget_[Targetchunk.chunkID] = 1;
        return basechunk;
    }

    reconstructionStart = std::chrono::steady_clock::now();
    memcpy(CombinedBuffer, basechunk.chunkPtr, basechunk.chunkSize);
    // greed init
    memcpy(MinBaseBuffer, basechunk.chunkPtr, basechunk.chunkSize);
    resultchunk.chunkSize = basechunk.chunkSize;
    resultchunk.chunkPtr = MinBaseBuffer;
    resultchunk.loadFromDisk = false;
    resultchunk.chunkID = basechunk.chunkID;
    resultchunk.FirstChildID = basechunk.FirstChildID;
    CandidateBaseReconstructionTime += std::chrono::steady_clock::now() - reconstructionStart;

    uint64_t compressionTrials = 1;
    xd3_encode_buffer(Targetchunk.chunkPtr, Targetchunk.chunkSize, basechunk.chunkPtr, basechunk.chunkSize, &resultchunk.saveSize, deltaMaxChunkBuffer); //*** resultchunk.saveSize save tmpMinDeltaSize only here

    if (basechunk.loadFromDisk)
        free(basechunk.chunkPtr); // free base chunk memory

    bool end = false;
    uint64_t tmpsaveSize = 0;
    while (!end && resultchunk.FirstChildID >= 0)
    {
        uint64_t tmpFatherID = resultchunk.chunkID;
        uint64_t tmpChildID = resultchunk.chunkID;

        reconstructionStart = std::chrono::steady_clock::now();
        uint64_t childId = resultchunk.FirstChildID;
        Chunk_t TmpChildChunk = offline_dataWrite_->Get_Chunk_MetaInfo(childId);
        uint8_t *basechunk_ptr = nullptr;
        cacheAccessCount++;
        bool NeedFreeChild = false;
        if (uint8_t *cachedPtr2 = chunkCache_.tryGet(childId, cachedSize); cachedPtr2 != nullptr)
        {
            cacheHitCount++;
            // memcpy(chi_basechunk_ptr_cache, cachedData.data(), TmpChildChunk.chunkSize);
            basechunk_ptr = cachedPtr2;
            basechunk_size = TmpChildChunk.chunkSize;
            // Since we are not using TmpChildChunk.chunkPtr, no need to manage it
            TmpChildChunk.loadFromDisk = false;
        }
        else
        {
            TmpChildChunk = offline_dataWrite_->Get_Chunk_Info(childId);
            basechunk_ptr = xd3_decode(TmpChildChunk.chunkPtr, TmpChildChunk.saveSize, CombinedBuffer, basechunk.chunkSize, &basechunk_size);
            NeedFreeChild = true;
            if (basechunk_ptr != nullptr)
            {
                // Cache the fully decoded chunk data
                // std::vector<uint8_t> dataToCache(basechunk_ptr, basechunk_ptr + basechunk_size);
                chunkCache_.insert(childId, basechunk_ptr, basechunk_size);
            }
        }

        CandidateBaseReconstructionTime += std::chrono::steady_clock::now() - reconstructionStart;
        // uint8_t *basechunk_ptr = xd3_decode(TmpChildChunk.chunkPtr, TmpChildChunk.saveSize, CombinedBuffer, basechunk.chunkSize, &basechunk_size);
        ++compressionTrials;
        xd3_encode_buffer(Targetchunk.chunkPtr, Targetchunk.chunkSize, basechunk_ptr, basechunk_size, &tmpsaveSize, deltaMaxChunkBuffer);
        if (tmpsaveSize < resultchunk.saveSize)
        {
            resultchunk.saveSize = tmpsaveSize;
            resultchunk.chunkID = TmpChildChunk.chunkID;
            resultchunk.chunkSize = TmpChildChunk.chunkSize;
            resultchunk.FirstChildID = TmpChildChunk.FirstChildID;
            reconstructionStart = std::chrono::steady_clock::now();
            memcpy(MinBaseBuffer, basechunk_ptr, TmpChildChunk.chunkSize);
            CandidateBaseReconstructionTime += std::chrono::steady_clock::now() - reconstructionStart;
        }
        if (TmpChildChunk.loadFromDisk)
            free(TmpChildChunk.chunkPtr); // free child chunk memory
        if (NeedFreeChild)
            free(basechunk_ptr); // free base chunk memory

        Chunk_t TmpBroChunk = TmpChildChunk;
        while (TmpBroChunk.FirstBroID >= 0)
        {
            reconstructionStart = std::chrono::steady_clock::now();
            uint64_t broId = TmpBroChunk.FirstBroID;
            uint8_t *bro_basechunk_ptr = nullptr;
            bool NeedFreeBro = false;

            cacheAccessCount++;
            if (uint8_t *cachedPtr3 = chunkCache_.tryGet(broId, cachedSize); cachedPtr3 != nullptr)
            {
                cacheHitCount++;
                TmpBroChunk = offline_dataWrite_->Get_Chunk_MetaInfo(broId);
                // memcpy(bro_basechunk_ptr_cache, cachedData.data(), TmpBroChunk.chunkSize);
                bro_basechunk_ptr = cachedPtr3;
                basechunk_size = TmpBroChunk.chunkSize;
                TmpBroChunk.loadFromDisk = false;
            }
            else
            {
                TmpBroChunk = offline_dataWrite_->Get_Chunk_Info(broId);
                bro_basechunk_ptr = xd3_decode(TmpBroChunk.chunkPtr, TmpBroChunk.saveSize, CombinedBuffer, basechunk.chunkSize, &basechunk_size);
                NeedFreeBro = true;
                if (bro_basechunk_ptr != nullptr)
                {
                    // std::vector<uint8_t> dataToCache(bro_basechunk_ptr, bro_basechunk_ptr + basechunk_size);
                    chunkCache_.insert(broId, bro_basechunk_ptr, basechunk_size);
                }
            }

            ++compressionTrials;
            CandidateBaseReconstructionTime += std::chrono::steady_clock::now() - reconstructionStart;
            xd3_encode_buffer(Targetchunk.chunkPtr, Targetchunk.chunkSize, bro_basechunk_ptr, basechunk_size, &tmpsaveSize, deltaMaxChunkBuffer); //*** resultchunk.saveSize save tmpMinDeltaSize only here
            if (tmpsaveSize < resultchunk.saveSize)
            {
                resultchunk.saveSize = tmpsaveSize;
                resultchunk.chunkID = TmpBroChunk.chunkID;
                resultchunk.chunkSize = TmpBroChunk.chunkSize;
                resultchunk.FirstChildID = TmpBroChunk.FirstChildID;
                reconstructionStart = std::chrono::steady_clock::now();
            memcpy(MinBaseBuffer, bro_basechunk_ptr, TmpBroChunk.chunkSize);
            CandidateBaseReconstructionTime += std::chrono::steady_clock::now() - reconstructionStart;
            }
            if (TmpBroChunk.loadFromDisk)
                free(TmpBroChunk.chunkPtr); // free bro chunk memory
            if (NeedFreeBro)
                free(bro_basechunk_ptr); // free base chunk memory
        }
        StatsHit(tmpFatherID, resultchunk.chunkID, BasechunkId);
        if (resultchunk.chunkID == tmpChildID)
        {
            end = true; // no more child or bro
        }
        else
        {
            basechunk.chunkSize = resultchunk.chunkSize;
            reconstructionStart = std::chrono::steady_clock::now();
            memcpy(CombinedBuffer, resultchunk.chunkPtr, resultchunk.chunkSize); // CombineBuffer is FatherNode
            CandidateBaseReconstructionTime += std::chrono::steady_clock::now() - reconstructionStart;
        }
    }
    SetTime(endMiDelta);
    SetTime(startMiDelta, endMiDelta, MiDeltaTime);
    trialBudget_[Targetchunk.chunkID] = compressionTrials;
    return resultchunk;
}

Chunk_t Design3::CutRandom(uint64_t BasechunkId, const Chunk_t Targetchunk,
                           uint64_t compressionTrials)
{
    SetTime(startMiDelta);
    std::vector<uint64_t> candidates;
    std::vector<uint64_t> pending{BasechunkId};
    std::unordered_set<uint64_t> seen;
    while (!pending.empty())
    {
        const uint64_t id = pending.back();
        pending.pop_back();
        if (!seen.insert(id).second)
            continue;
        candidates.push_back(id);
        const Chunk_t meta = offline_dataWrite_->Get_Chunk_MetaInfo(id);
        if (meta.FirstChildID >= 0)
            pending.push_back(meta.FirstChildID);
        if (meta.FirstBroID >= 0)
            pending.push_back(meta.FirstBroID);
    }

    Chunk_t resultchunk{};
    resultchunk.saveSize = UINT64_MAX;
    resultchunk.chunkPtr = MinBaseBuffer;
    resultchunk.loadFromDisk = false;
    resultchunk.chunkID = BasechunkId;
    if (candidates.empty() || compressionTrials == 0)
        return resultchunk;

    std::mt19937_64 rng(0x9e3779b97f4a7c15ULL ^ Targetchunk.chunkID);
    std::uniform_int_distribution<size_t> pick(0, candidates.size() - 1);
    std::shuffle(candidates.begin(), candidates.end(), rng);
    for (uint64_t attempt = 0; attempt < compressionTrials; ++attempt)
    {
        // Sample without replacement whenever the reachable pool is large
        // enough.  Only an oversized replayed budget falls back to repeated
        // draws, so the measured xdelta budget remains exact.
        const uint64_t candidateId = attempt < candidates.size()
            ? candidates[attempt]
            : candidates[pick(rng)];
        Chunk_t candidate = offline_dataWrite_->Get_Chunk_MetaInfo(candidateId);
        if (candidate.basechunkID < 0)
            candidate = offline_dataWrite_->Get_Chunk_Info(candidateId);
        else
            candidate = xd3_recursive_restore_offline_time(candidateId);

        size_t deltaSize = 0;
        xd3_encode_buffer(Targetchunk.chunkPtr, Targetchunk.chunkSize,
                          candidate.chunkPtr, candidate.chunkSize,
                          &deltaSize, deltaMaxChunkBuffer);
        ++randomTrialCount_;
        if (candidate.chunkPtr != nullptr && deltaSize < resultchunk.saveSize)
        {
            resultchunk.saveSize = deltaSize;
            resultchunk.chunkID = candidateId;
            resultchunk.chunkSize = candidate.chunkSize;
            resultchunk.FirstChildID = candidate.FirstChildID;
            memcpy(MinBaseBuffer, candidate.chunkPtr, candidate.chunkSize);
        }
        if (candidate.loadFromDisk && candidate.chunkPtr != nullptr)
            free(candidate.chunkPtr);
    }
    if (resultchunk.saveSize != UINT64_MAX)
        StatsHit(BasechunkId, resultchunk.chunkID, BasechunkId);
    SetTime(endMiDelta);
    SetTime(startMiDelta, endMiDelta, MiDeltaTime);
    return resultchunk;
}

void Design3::WriteTrialBudget() const
{
    std::ofstream out("./Design3TrialBudget.tsv", std::ios::app);
    if (!out.is_open())
    {
        cerr << "failed to write Design3 trial budget" << endl;
        return;
    }
    for (const auto &[chunkID, trials] : trialBudget_)
        out << chunkID << '\t' << trials << '\n';
}

void Design3::LoadTrialBudget()
{
    std::ifstream in("./Design3TrialBudget.tsv");
    uint64_t chunkID = 0;
    uint64_t trials = 0;
    while (in >> chunkID >> trials)
        trialBudget_[chunkID] = trials;
}
