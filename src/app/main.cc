#include <iostream>
#include <string>
#include <csignal>
#include <sstream>
#include <chrono>
#include <filesystem>
#include <algorithm>
#include <charconv>
#include <iomanip>
#include <unordered_set>

#include "../../include/allmethod.h"

using namespace std;

void signalHandler(int signum)
{
    cout << "Interrupt signal (" << signum << ") received.\n";
    exit(signum);
}

int main(int argc, char **argv)
{
    signal(SIGINT, signalHandler);
    CommandLine_t CmdLine;
    // uint32_t chunkingType;
    // uint32_t compressionMethod;
    // uint32_t backupNum;
    // string dirName;
    string myName = "DFree";

    vector<string> readfileList;
    vector<size_t> gcKeepCounts;

    const char optString[] = "i:m:c:n:r:a:b:t:H:o:R:T:B:P:K:";
    // if (argc != sizeof(optString) && argc != sizeof(optString) - 2 && argc != sizeof(optString) - 4 && argc != sizeof(optString) - 6 && argc != sizeof(optString) - 8 && argc != sizeof(optString) - 10 && argc != sizeof(optString) - 12 && argc != sizeof(optString) - 14 && argc != sizeof(optString) - 16)
    // {
    //     cout << "argc is " << argc << endl;
    //     cout << "Usage: " << argv[0] << " -i <input file> -m <chunking method> -c <compression method> -n <process number> -r <Bisearch fault ratio> -a <False Filter Fixed parameters> -b <0 = fixed parameter> -t <0 = No meta-guided> -H <Multi Header num>" << endl;
    //     return 0;
    // }

    // Grab command-line instructions
    int option = 0;
    while ((option = getopt(argc, argv, optString)) != -1)
    {
        switch (option)
        {
        case 'i':
            CmdLine.dirName.assign(optarg);
            break;
        case 'c':
            CmdLine.chunkingType = atoi(optarg);
            break;
        case 'm':
            CmdLine.compressionMethod = atoi(optarg);
            break;
        case 'n':
            CmdLine.backupNum = atoi(optarg);
            break;
        case 'r':
            CmdLine.ratio = atoi(optarg);
            break;
        case 'a':
            CmdLine.AcceptThreshold = atoi(optarg);
            break;
        case 'b':
            CmdLine.IsFalseFilter = atoi(optarg);
            break;
        case 't':
            CmdLine.TurnOnNameHash = atoi(optarg);
            break;
        case 'H':
            CmdLine.MultiHeaderChunk = atoi(optarg);
            break;
        case 'o':
            CmdLine.offlineMethod = atoi(optarg);
            break;
        case 'R': // for restore
            CmdLine.enableRestore = atoi(optarg);
            break;
        case 'T':
            CmdLine.Threshold = atoi(optarg);
            break;
        case 'B':
            CmdLine.batchSize = atoi(optarg);
            break;
        case 'P':
            CmdLine.reorderInterval = atoi(optarg);
            break;
        case 'K':
        {
            size_t keep = 0;
            const char *end = optarg + strlen(optarg);
            const auto parsed = std::from_chars(optarg, end, keep);
            if (parsed.ec != std::errc{} || parsed.ptr != end)
            {
                cerr << "-K requires a nonnegative backup count" << endl;
                return 1;
            }
            gcKeepCounts.push_back(keep);
            break;
        }
        default:
            break;
        }
    }
    if (CmdLine.dirName.empty() || CmdLine.chunkingType == -1 || CmdLine.compressionMethod == -1 || CmdLine.backupNum == -1)
    {
        cout << "Usage: " << argv[0] << " -i <input file> -c <chunking method> -m <compression method> -n <process number> [OPTIONS...]" << endl;
        cout << "Mandatory arguments:" << endl;
        cout << "  -i: Input directory" << endl;
        cout << "  -c: Chunking type (integer)" << endl;
        cout << "  -m: Compression method (integer)" << endl;
        cout << "  -n: Number of versions/backups to process" << endl;
        cout << "  -B: Versions per online/offline batch (default: 10)" << endl;
        cout << "  -P: Offline batches between full group reorders (default: 1)" << endl;
        cout << "  -K: Report GC liveness retaining the latest K backups (repeatable)" << endl;
        return 1;
    }
    if (CmdLine.batchSize <= 0)
    {
        cout << "Batch size must be positive" << endl;
        return 1;
    }
    if (CmdLine.reorderInterval <= 0)
    {
        cout << "Reorder interval must be positive" << endl;
        return 1;
    }
    std::sort(gcKeepCounts.begin(), gcKeepCounts.end());
    gcKeepCounts.erase(std::unique(gcKeepCounts.begin(), gcKeepCounts.end()), gcKeepCounts.end());
    if (!gcKeepCounts.empty() && gcKeepCounts.back() > static_cast<size_t>(CmdLine.backupNum))
    {
        cerr << "-K cannot exceed the number of backups processed (-n)" << endl;
        return 1;
    }

    constexpr const char *kDesign3TrialBudgetPath = "./Design3TrialBudget.tsv";
    if (CmdLine.offlineMethod == Design3_)
    {
        std::error_code traceError;
        std::filesystem::remove(kDesign3TrialBudgetPath, traceError);
    }
    else if (CmdLine.offlineMethod == Design3_Random_ &&
             !std::filesystem::exists(kDesign3TrialBudgetPath))
    {
        cerr << "Design3-Random requires " << kDesign3TrialBudgetPath
             << "; run -o " << Design3_ << " first with the same input and batch size" << endl;
        return 1;
    }

    AbsMethod *absMethodObj = nullptr, *OfflineAbsMethodObj = nullptr;
    Chunker *chunkerObj = new Chunker(CmdLine.chunkingType);

    MessageQueue<Chunk_t> *chunkerMQ = new MessageQueue<Chunk_t>(CHUNK_QUEUE_SIZE);

    switch (CmdLine.compressionMethod)
    {
    case DEDUP:
    {
        absMethodObj = new Dedup();
        break;
    }
    case NTRANSFORM:
    {
        absMethodObj = new NTransForm();
        break;
    }
    case FINESSE:
    {
        absMethodObj = new Finesse();
        break;
    }
    case ODESS:
    {
        absMethodObj = new Odess(CmdLine.offlineMethod);
        break;
    }
    case ODESS_REBASE_NEW_BASE:
    {
        if (CmdLine.offlineMethod >= 0)
        {
            cerr << "ODESS_REBASE_NEW_BASE is an online-only baseline; omit -o" << endl;
            return 1;
        }
        absMethodObj = new Odess(-1, true);
        break;
    }
    case PALANTIR:
    {
        absMethodObj = new Palantir();
        break;
    }
    case BiSEARCH:
    {
        absMethodObj = new BiSearch(CmdLine.ratio); // Ratio is used to debug false filter, which is not used now.
        break;
    }
    case ODESS_MI_BL:
    {
        absMethodObj = new OdessMiBL();
        break;
    }
    case ODESS_MI_DF:
    {
        absMethodObj = new OdessMiDF();
        break;
    }
    case ODESS_MI_BL2:
    {
        absMethodObj = new OdessMiBL2();
        break;
    }
    case ODESS_MI_BL3:
    {
        absMethodObj = new OdessMiBL3();
        break;
    }
    case ODESS_ML_LOG2:
    {
        absMethodObj = new OdessMLLog2();
        break;
    }
    case ODESS_ML_LESS4:
    {
        absMethodObj = new OdessMLLess4();
        break;
    }
    case Tree_Cut:
    {
        absMethodObj = new TreeCut();
        break;
    }

    case Tree_Greedy:
    {
        absMethodObj = new TreeGreedy();
        break;
    }
    case All_Greedy:
    {
        absMethodObj = new AllGreedy(); // 14
        break;
    }
    case Tree_Cut_Layer:
    {
        absMethodObj = new TreeCutLayer(); // 15
        break;
    }
    case Tree_Cache:
    {
        absMethodObj = new TreeCache();
        break;
    }
    case Tree_Cache2:
    {
        absMethodObj = new TreeCache2();
        break;
    }
    case SUBTREE_REDUCTION:
    {
        absMethodObj = new SubTreeReduction(); // 18
        break;
    }
    case All_Greedy_LRU:
    {
        absMethodObj = new AllGreedyLRU();
        break;
    }
    case ALL_Greddy_LFU:
    {
        absMethodObj = new AllGreedyLFU();
        break;
    }
    default:
        break;
    }

    tool::traverse_dir(CmdLine.dirName, readfileList, nofilter);
    sort(readfileList.begin(), readfileList.end(), AbsMethod::compareNat);
    if (!gcKeepCounts.empty() &&
        (CmdLine.backupNum < 0 || static_cast<size_t>(CmdLine.backupNum) > readfileList.size()))
    {
        cerr << "GC liveness requires all requested backups to exist" << endl;
        return 1;
    }

    boost::thread *thTmp[2] = {nullptr};
    boost::thread::attributes attrs;
    attrs.set_stack_size(THREAD_STACK_SIZE);
    chunkerObj->SetOutputMQ(chunkerMQ);
    absMethodObj->SetInputMQ(chunkerMQ);
    absMethodObj->dataWrite_ = new dataWrite();
    absMethodObj->AcceptThreshold = CmdLine.AcceptThreshold;
    absMethodObj->IsFalseFilter = CmdLine.IsFalseFilter;
    absMethodObj->TurnOnNameHash = CmdLine.TurnOnNameHash;
    const bool standaloneOdess =
        (CmdLine.compressionMethod == ODESS ||
         CmdLine.compressionMethod == ODESS_REBASE_NEW_BASE) && CmdLine.offlineMethod < 0;
    const bool standaloneIdeal = CmdLine.compressionMethod == All_Greedy && CmdLine.offlineMethod < 0;
    absMethodObj->UseFieldIndexEstimate = CmdLine.offlineMethod >= 0 || standaloneOdess || standaloneIdeal;
    chunkerObj->MULTI_HEADER_CHUNK = CmdLine.MultiHeaderChunk;

    auto CreateOfflineMethod = [&]() -> AbsMethod *
    {
        switch (CmdLine.offlineMethod)
        {
        case Offline_Greedy: return new OfflineAllGreedy();
        case Offline_Tree_Cut: return new OfflineTreeCut();
        case Offline_Tree_Cut_Layer: return new OfflineTreeCutLayer();
        case Offline_Tree_Cache: return new OfflineTreeCache();
        case Offline_Tree_Feature: return new OfflineTreeFeature();
        case Offline_Tree_Cut_Layer_Ignore: return new OfflineTreeCutLayerIgnore();
        case Offline_Tree_Feature_LRU: return new OfflineTreeFeatureLru();
        case Greedy_: return new Greedy();
        case Design1_: return new Design1();
        case Design3_R_: return new Design3_R();
        case Design3_: return new Design3();
        case Design3_S_: return new Design3_S();
        case Design3_G_: return new Design3_G();
        case Design3_GT_: return new Design3_GT();
        case Design3_A_: return new Design3_A();
        case Design3_Basic_: return new Design3_Basic();
        case Design3_D_: return new Design3_D();
        case Design3_Random_: return new Design3_Random();
        default: return nullptr;
        }
    };

    uint64_t previousOfflineChunkBoundary = 0;
    string activeOfflineGeneration;
    // Sum the same per-version online wall-clock time reported by
    // Version_log(), then emit it when this batch enters offline processing.
    double currentBatchOnlineSeconds = 0.0;
    // Chunk ID upper bound after each online backup. Offline per-backup
    // arrival counts use adjacent boundaries to identify newly added chunks.
    std::vector<uint64_t> backupChunkBoundaries;
    backupChunkBoundaries.reserve(CmdLine.backupNum);

    // During an online batch, historical chunks are represented by the last
    // offline generation while chunks added since that generation are still
    // raw in the inline containers. Count exactly those payload bytes to get
    // the physical size of the currently active representation.
    auto GetOnlineStatePhysicalBytes = [&]() -> uint64_t
    {
        uint64_t physicalBytes = OfflineAbsMethodObj
            ? OfflineAbsMethodObj->uniquechunkSize
            : 0;
        const auto &chunks = absMethodObj->dataWrite_->chunklist;
        const size_t firstNewChunk = std::min<size_t>(previousOfflineChunkBoundary, chunks.size());
        for (size_t id = firstNewChunk; id < chunks.size(); ++id)
        {
            const Chunk_t &chunk = chunks[id];
            physicalBytes += chunk.deltaFlag == NO_DELTA
                ? chunk.chunkSize
                : chunk.saveSize;
        }
        return physicalBytes;
    };

    auto UpdateIndexEntryCounts = [](AbsMethod *target, const AbsMethod *online)
    {
        target->FPIndexEntryCount = online->FPindex.size();
        target->FeatureIndexEntryCount = online->table.Tree_SFIndex.size();
        if (const auto *odess = dynamic_cast<const Odess *>(online))
        {
            target->GroupIndexEntryCount = odess->GroupIndexEntryCount;
            target->GroupIndexReferenceCount = odess->GroupIndexReferenceCount;
        }
        else
        {
            target->GroupIndexEntryCount = online->rootChunkMap ? online->rootChunkMap->size() : 0;
            target->GroupIndexReferenceCount = online->rootChunkMap ? online->uniquechunkNum : 0;
        }
    };

    auto RunOfflineBatch = [&](int batchNumber, int completedVersions)
    {
        if (CmdLine.offlineMethod < 0)
            return;
        if (absMethodObj->rootChunkMap == nullptr)
        {
            cerr << "offline batch processing requires an online rootChunkMap" << endl;
            return;
        }

        AbsMethod *batchMethod = CreateOfflineMethod();
        if (batchMethod == nullptr)
        {
            cerr << "unsupported offline method" << endl;
            return;
        }

        batchMethod->TREE_INSERT_SAVE_THRESHOLD = CmdLine.Threshold;
        batchMethod->dataWrite_ = absMethodObj->dataWrite_;
        // The online map remains alive for later batches.  Each offline pass
        // owns a snapshot and may safely destroy it when replaced.
        batchMethod->rootChunkMap = new std::unordered_map<uint64_t, std::vector<uint64_t>>(*absMethodObj->rootChunkMap);
        batchMethod->offline_dataWrite_ = new dataWrite();
        bool fullReorder = OfflineAbsMethodObj == nullptr ||
                           CmdLine.reorderInterval == 1 ||
                           batchNumber % CmdLine.reorderInterval == 0 ||
                           completedVersions == CmdLine.backupNum;
        if (!fullReorder && dynamic_cast<Design3 *>(batchMethod) == nullptr &&
            dynamic_cast<Design3_G *>(batchMethod) == nullptr)
        {
            cout << "Append-only batches are unsupported by this method; forcing a full reorder" << endl;
            fullReorder = true;
        }

        if (OfflineAbsMethodObj != nullptr)
        {
            dataWrite *previousSource = OfflineAbsMethodObj->offline_dataWrite_;
            if (fullReorder)
                batchMethod->offline_dataWrite_->SetPreviousGenerationSource(
                    previousSource, previousOfflineChunkBoundary);
            if (auto *method = dynamic_cast<Design3 *>(batchMethod))
            {
                method->SetPreviousOfflineSource(previousSource, previousOfflineChunkBoundary);
                method->SetAppendOnly(!fullReorder);
            }
            else if (auto *method = dynamic_cast<Design3_D *>(batchMethod))
                method->SetPreviousOfflineSource(previousSource, previousOfflineChunkBoundary);
            else if (auto *method = dynamic_cast<Design3_G *>(batchMethod))
            {
                method->SetPreviousOfflineSource(previousSource, previousOfflineChunkBoundary);
                method->SetAppendOnly(!fullReorder);
            }
            else if (auto *method = dynamic_cast<Design3_S *>(batchMethod))
                method->SetPreviousOfflineSource(previousSource, previousOfflineChunkBoundary);
            else
            {
                cerr << "incremental offline batches are currently supported only by Design3/D/G/S" << endl;
                delete batchMethod;
                return;
            }
        }

        const std::filesystem::path offlineRoot("./OfflineContainers");
        const string generationName = fullReorder
            ? "batch_" + to_string(batchNumber)
            : activeOfflineGeneration;
        const std::filesystem::path generationDir = offlineRoot / generationName;
        const string generationPath = generationDir.string() + "/";
        std::filesystem::create_directories(generationDir);
        batchMethod->offline_dataWrite_->setContainerPath(generationPath);
        if (!fullReorder && OfflineAbsMethodObj != nullptr)
            batchMethod->offline_dataWrite_->ReusePreviousGeneration(
                OfflineAbsMethodObj->offline_dataWrite_, previousOfflineChunkBoundary);

        auto startBatch = std::chrono::high_resolution_clock::now();
        if (CmdLine.offlineMethod == Design3_)
        {
            const size_t firstBackupIndex =
                static_cast<size_t>((batchNumber - 1) * CmdLine.batchSize);
            const size_t endBackupIndex = static_cast<size_t>(completedVersions);
            const size_t boundedEndBackupIndex =
                std::min(endBackupIndex, backupChunkBoundaries.size());
            std::vector<uint64_t> newChunkCounts(
                boundedEndBackupIndex - firstBackupIndex, 0);
            std::vector<std::unordered_set<uint64_t>> groupsWithNewChunks(
                boundedEndBackupIndex - firstBackupIndex);
            const uint64_t firstBatchChunkID = firstBackupIndex == 0
                ? 0
                : backupChunkBoundaries[firstBackupIndex - 1];
            const uint64_t endBatchChunkID = boundedEndBackupIndex == 0
                ? 0
                : backupChunkBoundaries[boundedEndBackupIndex - 1];

            // Walk the map once. Each unique chunk belongs to one rootChunkMap
            // entry; its ID range identifies which backup introduced it.
            for (const auto &group : *batchMethod->rootChunkMap)
            {
                const uint64_t groupRoot = group.first;
                for (uint64_t chunkID : group.second)
                {
                    if (chunkID < firstBatchChunkID || chunkID >= endBatchChunkID)
                        continue;

                    const auto backupBoundary = std::upper_bound(
                        backupChunkBoundaries.begin() + firstBackupIndex,
                        backupChunkBoundaries.begin() + boundedEndBackupIndex,
                        chunkID);
                    const size_t backupIndex = static_cast<size_t>(
                        backupBoundary - backupChunkBoundaries.begin());
                    const size_t localBackupIndex = backupIndex - firstBackupIndex;
                    ++newChunkCounts[localBackupIndex];
                    groupsWithNewChunks[localBackupIndex].insert(groupRoot);
                }
            }

            for (size_t backupIndex = firstBackupIndex;
                 backupIndex < boundedEndBackupIndex;
                 ++backupIndex)
            {
                const size_t localBackupIndex = backupIndex - firstBackupIndex;
                cout << "Backup " << (backupIndex + 1)
                     << " new chunks entering offline batch: "
                     << newChunkCounts[localBackupIndex] << endl;
                cout << "Backup " << (backupIndex + 1)
                     << " groups with new chunks: "
                     << groupsWithNewChunks[localBackupIndex].size() << endl;
            }
        }
        if (OfflineAbsMethodObj == nullptr)
            cout << "Offline input: all chunks from the online/raw containers" << endl;
        else if (!fullReorder)
            cout << "Offline input: append-only; old chunks remain in "
                 << generationName << ", new chunks are compressed and appended" << endl;
        else
            cout << "Offline input: chunkID < " << previousOfflineChunkBoundary
                 << " copied from the previous offline generation; later chunkIDs compressed from online/raw containers" << endl;
        batchMethod->ProcessTrace();
        const auto finalFlushStart = std::chrono::high_resolution_clock::now();
        batchMethod->offline_dataWrite_->ProcessLastContainer();
        const auto finalFlushEnd = std::chrono::high_resolution_clock::now();
        if (fullReorder)
            batchMethod->ReorderFinalFlushTime = finalFlushEnd - finalFlushStart;
        auto endBatch = std::chrono::high_resolution_clock::now();
        const double batchSeconds =
            std::chrono::duration_cast<std::chrono::duration<double>>(endBatch - startBatch).count();

        if (!fullReorder && OfflineAbsMethodObj != nullptr)
        {
            batchMethod->uniquechunkNum += OfflineAbsMethodObj->uniquechunkNum;
            batchMethod->uniquechunkSize += OfflineAbsMethodObj->uniquechunkSize;
            batchMethod->basechunkNum += OfflineAbsMethodObj->basechunkNum;
            batchMethod->basechunkSize += OfflineAbsMethodObj->basechunkSize;
            batchMethod->deltachunkNum += OfflineAbsMethodObj->deltachunkNum;
            batchMethod->deltachunkSize += OfflineAbsMethodObj->deltachunkSize;
            batchMethod->DCESum += OfflineAbsMethodObj->DCESum;
            batchMethod->logicalchunkNum = absMethodObj->logicalchunkNum;
            batchMethod->logicalchunkSize = absMethodObj->logicalchunkSize;
        }

        cout << "----------------------online batch--------------------------" << endl;
        cout << "Online Batch " << batchNumber << " completed after "
             << currentBatchOnlineSeconds << " s" << endl;
        cout << "----------------------offline batch-------------------------" << endl;
        cout << "Batch " << batchNumber << " completed after " << batchSeconds << " s" << endl;
        cout << "Versions included: " << completedVersions << endl;
        cout << "RestoreChunkTime: " << batchMethod->RestoreChunkTime.count() << "s" << endl;
        if (CmdLine.offlineMethod == Design3_ || CmdLine.offlineMethod == Design3_G_ ||
            CmdLine.offlineMethod == Design3_GT_ || CmdLine.offlineMethod == Design3_Basic_)
        {
            cout << "Base Reconstruction Time: " << batchMethod->CandidateBaseReconstructionTime.count() << "s" << endl;
            cout << "Encode Trial Time: " << batchMethod->EncodeTime.count() << "s" << endl;
        }
        cout << "Reordered chunks: " << batchMethod->ReorderedChunkNum
             << ", stored bytes: " << batchMethod->ReorderedStoredSize << endl;
        cout << "Reorder read time: " << batchMethod->ReorderReadTime.count() << "s" << endl;
        cout << "Reorder staging time: " << batchMethod->ReorderStageTime.count() << "s" << endl;
        cout << "Reorder write time: " << batchMethod->ReorderWriteTime.count() << "s" << endl;
        cout << "Reorder final container flush time: "
             << batchMethod->ReorderFinalFlushTime.count() << "s" << endl;
        const auto reorderTotalTime = batchMethod->ReorderReadTime +
                                      batchMethod->ReorderStageTime +
                                      batchMethod->ReorderWriteTime +
                                      batchMethod->ReorderFinalFlushTime;
        cout << "Reorder total operation time: " << reorderTotalTime.count() << "s" << endl;
        cout << "Offline Compression ratio " << (double)absMethodObj->logicalchunkSize / (double)batchMethod->uniquechunkSize << endl;
        cout << "Overall DRR after offline batch: "
             << (batchMethod->uniquechunkSize > 0
                     ? (double)absMethodObj->logicalchunkSize / (double)batchMethod->uniquechunkSize
                     : 0.0)
             << " (logical bytes / stored payload bytes)" << endl;
        cout << "Overall DCE after offline batch: ";
        if (batchMethod->deltachunkNum > 0)
            cout << batchMethod->DCESum / (double)batchMethod->deltachunkNum << endl;
        else
            cout << "N/A (no delta chunks)" << endl;
        cout << "Offline Throughput " << (double)absMethodObj->logicalchunkSize / batchSeconds / 1024 / 1024 << " MiB/s" << endl;

        if (auto *odess = dynamic_cast<Odess *>(absMethodObj))
            odess->RefreshGroupIndexCounts(
                batchMethod->offline_dataWrite_, absMethodObj->dataWrite_->chunklist.size());
        UpdateIndexEntryCounts(batchMethod, absMethodObj);
        batchMethod->PrintOffline(batchSeconds, CmdLine);

        // A full reorder produces a self-contained new generation, so old
        // generation directories can be reclaimed.  Append-only batches
        // keep using the active directory and must retain it.
        std::error_code cleanupError;
        uintmax_t removedGenerationCount = 0;
        if (fullReorder)
        {
            for (const auto &entry : std::filesystem::directory_iterator(offlineRoot, cleanupError))
            {
                const string entryName = entry.path().filename().string();
                if (entryName.rfind("batch_", 0) == 0 && entryName != generationName && entry.is_directory())
                {
                    removedGenerationCount += std::filesystem::remove_all(entry.path(), cleanupError);
                    if (cleanupError)
                        break;
                }
            }
        }
        if (cleanupError)
            cerr << "failed to remove obsolete offline generations: " << cleanupError.message() << endl;
        else if (removedGenerationCount > 0)
            cout << "Removed " << removedGenerationCount << " files from obsolete offline generations" << endl;

        delete OfflineAbsMethodObj;
        OfflineAbsMethodObj = batchMethod;
        activeOfflineGeneration = generationName;
        previousOfflineChunkBoundary = absMethodObj->dataWrite_->chunklist.size();
        currentBatchOnlineSeconds = 0.0;
    };

    auto startsum = std::chrono::high_resolution_clock::now();
    double MTarTime = 0;
    if (CmdLine.chunkingType == MTAR || CmdLine.chunkingType == MTAROdess || CmdLine.chunkingType == MTARPalantir)
    {
        chunkerObj->MTar(readfileList, CmdLine.backupNum);
    }
    for (auto i = 0; i < CmdLine.backupNum; i++)
    {
        auto startTmp = std::chrono::high_resolution_clock::now();
        // set backup name
        chunkerObj->LoadChunkFile(readfileList[i]);
        absMethodObj->SetFilename(readfileList[i]);
        absMethodObj->dataWrite_->SetFilename(readfileList[i]);
        // thread running
        // if (chunkingType == TAR_MultiHeader)
        // {
        //     chunkerObj->SetHeaderChunkSize(uint64_t(ratio));
        // }
        thTmp[0] = new boost::thread(attrs, boost::bind(&Chunker::Chunking, chunkerObj));
        thTmp[1] = new boost::thread(attrs, boost::bind(&AbsMethod::ProcessTrace, absMethodObj));
        for (auto it : thTmp)
        {
            it->join();
        }
        // chunkerObj->WriteBoundariesToFile();
        // chunkerObj->ClearBoundaries();
        for (auto it : thTmp)
        {
            delete it;
        }
        auto endTmp = std::chrono::high_resolution_clock::now();
        auto TimeTmp = std::chrono::duration_cast<std::chrono::duration<double>>(endTmp - startTmp).count();
        double onlineVersionSeconds = TimeTmp;
        if (CmdLine.compressionMethod != 5)

        {
            if (CmdLine.chunkingType == MTAR)
            {
                absMethodObj->Version_log(TimeTmp + chunkerObj->MTarTime[i]);
                onlineVersionSeconds += chunkerObj->MTarTime[i];
                MTarTime += chunkerObj->MTarTime[i];
            }
            else
                absMethodObj->Version_log(TimeTmp);
        }
        else
            absMethodObj->Version_log(TimeTmp, chunkerObj->ChunkTime.count());

        currentBatchOnlineSeconds += onlineVersionSeconds;
        backupChunkBoundaries.push_back(absMethodObj->dataWrite_->chunklist.size());

        if (CmdLine.offlineMethod >= 0)
        {
            UpdateIndexEntryCounts(absMethodObj, absMethodObj);
            absMethodObj->PrintIndexOverhead(
                cout, "Index estimate after online backup " + to_string(i + 1));
            const uint64_t onlinePhysicalBytes = GetOnlineStatePhysicalBytes();
            cout << "Overall DRR after online version " << (i + 1) << ": "
                 << (onlinePhysicalBytes > 0
                         ? (double)absMethodObj->logicalchunkSize / (double)onlinePhysicalBytes
                         : 0.0)
                 << " (logical bytes / active stored payload bytes)" << endl;
            cout << "Overall DCE after online version " << (i + 1) << ": ";
            if (OfflineAbsMethodObj && OfflineAbsMethodObj->deltachunkNum > 0)
                cout << OfflineAbsMethodObj->DCESum /
                           (double)OfflineAbsMethodObj->deltachunkNum
                     << " (over offline-compressed delta chunks; inline raw chunks excluded)" << endl;
            else
                cout << "N/A (no offline-compressed delta chunks yet)" << endl;
        }
        else if (standaloneOdess)
        {
            absMethodObj->PrintOdessIndexOverhead(
                cout, "Index estimate after online backup " + to_string(i + 1));
            if (const auto *odess = dynamic_cast<const Odess *>(absMethodObj);
                odess != nullptr && odess->IsPromoteNewBaseBaseline())
                odess->PrintRebaseStats(cout, i + 1);
        }
        else if (standaloneIdeal)
        {
            absMethodObj->PrintIdealIndexOverhead(
                cout, "Index estimate after online backup " + to_string(i + 1));
        }

        if (CmdLine.offlineMethod >= 0 &&
            ((i + 1) % CmdLine.batchSize == 0 || i + 1 == CmdLine.backupNum))
        {
            RunOfflineBatch(static_cast<int>((i + 1 + CmdLine.batchSize - 1) / CmdLine.batchSize), i + 1);
        }
    }

    auto endsum = std::chrono::high_resolution_clock::now();
    auto sumTime = (endsum - startsum);
    auto sumTimeInSeconds = std::chrono::duration_cast<std::chrono::duration<double>>(endsum - startsum).count();
    std::cout << "Time taken by for loop: " << sumTimeInSeconds << " s " << std::endl;
    if (CmdLine.chunkingType == MTAR)
        sumTimeInSeconds += MTarTime;
    tool::Logging(myName.c_str(), "logical Chunk Num is %d\n", absMethodObj->logicalchunkNum);
    tool::Logging(myName.c_str(), "unique Chunk Num is %d\n", absMethodObj->uniquechunkNum);
    tool::Logging(myName.c_str(), "Total logical size is %lu\n", absMethodObj->logicalchunkSize);
    tool::Logging(myName.c_str(), "Total compressed size is %lu\n", absMethodObj->uniquechunkSize);
    tool::Logging(myName.c_str(), "Compression ratio is %.4f\n", (double)absMethodObj->logicalchunkSize / (double)absMethodObj->uniquechunkSize);

    cout << "logical read bytes: " << absMethodObj->dataWrite_->logicalReadBytes << endl;
    cout << "physical read bytes: " << absMethodObj->dataWrite_->physicalReadBytes << endl;
    cout << "read amplification: " << (double)absMethodObj->dataWrite_->physicalReadBytes / absMethodObj->dataWrite_->logicalReadBytes << endl;

    if (CmdLine.compressionMethod != 5)
        absMethodObj->PrintChunkInfo(sumTimeInSeconds, CmdLine);
    else
        absMethodObj->PrintChunkInfo(sumTimeInSeconds, CmdLine, chunkerObj->ChunkTime.count());

    string fileName = "C" + to_string(CmdLine.chunkingType) + "_M" + to_string(CmdLine.compressionMethod);
    // absMethodObj->dataWrite_->Save_to_File_unique(fileName);

    if (!gcKeepCounts.empty())
    {
        if (CmdLine.offlineMethod >= 0 && OfflineAbsMethodObj == nullptr)
        {
            cerr << "GC liveness: no offline representation was produced" << endl;
            return 1;
        }
        const auto &recipes = *absMethodObj->dataWrite_;
        const auto &activeStorage = OfflineAbsMethodObj
            ? *OfflineAbsMethodObj->offline_dataWrite_ : recipes;
        if (!recipes.PrintChunkLiveness(activeStorage, readfileList, CmdLine.backupNum,
                                        gcKeepCounts, cout))
            return 1;
    }

    if (CmdLine.enableRestore)
    {
        double RestoreTimeSum = 0;
        const bool collectRestoreDependencyDepth =
            CmdLine.compressionMethod == 21 ||
            (CmdLine.compressionMethod == 3 && CmdLine.offlineMethod < 0) ||
            (CmdLine.compressionMethod == 14 && CmdLine.offlineMethod < 0) ||
            CmdLine.offlineMethod == 10;
        dataWrite *dependencyStatsData = CmdLine.offlineMethod >= 0
            ? OfflineAbsMethodObj->offline_dataWrite_
            : absMethodObj->dataWrite_;
        if (collectRestoreDependencyDepth)
        {
            dependencyStatsData->trackRestoreDependencyDepth = true;
            dependencyStatsData->restoreDependencyBaseCountHistogram.clear();
            dependencyStatsData->restoreDeltaChunkCount = 0;
        }

        if(CmdLine.offlineMethod >= 0)
        {
            OfflineAbsMethodObj->offline_dataWrite_->physicalReadBytes = 0;
            OfflineAbsMethodObj->offline_dataWrite_->logicalReadBytes = 0;
            OfflineAbsMethodObj->offline_dataWrite_->restoreIOTime = std::chrono::duration<double>(0);
            OfflineAbsMethodObj->offline_dataWrite_->restoreDecodeTime = std::chrono::duration<double>(0);
            OfflineAbsMethodObj->offline_dataWrite_->restoreDecodeCount = 0;
        }
        else
        {
            absMethodObj->dataWrite_->physicalReadBytes = 0;
            absMethodObj->dataWrite_->logicalReadBytes = 0;
            absMethodObj->dataWrite_->restoreIOTime = std::chrono::duration<double>(0);
            absMethodObj->dataWrite_->restoreDecodeTime = std::chrono::duration<double>(0);
            absMethodObj->dataWrite_->restoreDecodeCount = 0;
        }

        for (auto i = 0; i < CmdLine.backupNum; i++)
        {
            // 先清空cache，保证本轮统计独立
            if (CmdLine.offlineMethod >= 0)
                OfflineAbsMethodObj->offline_dataWrite_->ClearContainerCache();
            else
                absMethodObj->dataWrite_->ClearContainerCache();

            uint64_t prevPhysicalRead = 0, prevLogicalRead = 0;
            if (CmdLine.offlineMethod >= 0)
            {
                prevPhysicalRead = OfflineAbsMethodObj->offline_dataWrite_->physicalReadBytes;
                prevLogicalRead = OfflineAbsMethodObj->offline_dataWrite_->logicalReadBytes;
            }
            else
            {
                prevPhysicalRead = absMethodObj->dataWrite_->physicalReadBytes;
                prevLogicalRead = absMethodObj->dataWrite_->logicalReadBytes;
            }

            auto startTmp = std::chrono::high_resolution_clock::now();
            if (CmdLine.offlineMethod >= 0)
            {
                OfflineAbsMethodObj->offline_dataWrite_->RecipeMap = absMethodObj->dataWrite_->RecipeMap;
                OfflineAbsMethodObj->offline_dataWrite_->restoreFile(readfileList[i]);
            }
            else
                absMethodObj->dataWrite_->restoreFile(readfileList[i]);

            auto endTmp = std::chrono::high_resolution_clock::now();
            auto TimeTmp = std::chrono::duration_cast<std::chrono::duration<double>>(endTmp - startTmp).count();
            RestoreTimeSum += TimeTmp;

            // 记录恢复后的物理/逻辑读字节
            uint64_t curPhysicalRead = 0, curLogicalRead = 0;
            if (CmdLine.offlineMethod >= 0)
            {
                curPhysicalRead = OfflineAbsMethodObj->offline_dataWrite_->physicalReadBytes;
                curLogicalRead = OfflineAbsMethodObj->offline_dataWrite_->logicalReadBytes;
            }
            else
            {
                curPhysicalRead = absMethodObj->dataWrite_->physicalReadBytes;
                curLogicalRead = absMethodObj->dataWrite_->logicalReadBytes;
            }

            uint64_t versionPhysicalRead = curPhysicalRead - prevPhysicalRead;
            uint64_t versionLogicalRead = curLogicalRead - prevLogicalRead;
            double versionReadAmplification = versionLogicalRead > 0 ? (double)versionPhysicalRead / versionLogicalRead : 0.0;

            cout << "----------------------restore-------------------------" << std::endl;
            cout << "Version " << i << endl;
            cout << "Restore time: " << TimeTmp << " s" << endl;
            cout << "Version logical read bytes: " << versionLogicalRead << endl;
            cout << "Version physical read bytes: " << versionPhysicalRead << endl;
            cout << "Version read amplification: " << versionReadAmplification << endl;
            if (CmdLine.offlineMethod >= 0)
            {
                cout << "before visit container: " << OfflineAbsMethodObj->offline_dataWrite_->single << std::endl;
                cout << "after visit container: " << OfflineAbsMethodObj->offline_dataWrite_->multi << std::endl;
                cout << "total visit container: " << OfflineAbsMethodObj->offline_dataWrite_->single + OfflineAbsMethodObj->offline_dataWrite_->multi << std::endl;
                cout << "IO in restore: " << OfflineAbsMethodObj->offline_dataWrite_->restoreIOTime.count() << " s " << std::endl;
                cout << "Decode time in restore: " << OfflineAbsMethodObj->offline_dataWrite_->restoreDecodeTime.count() << " s " << std::endl;
                cout << "Decode count in restore: " << OfflineAbsMethodObj->offline_dataWrite_->restoreDecodeCount << endl;
                cout << "decode count / restore chunk: " << (double)OfflineAbsMethodObj->offline_dataWrite_->restoreDecodeCount / OfflineAbsMethodObj->offline_dataWrite_->restoreChunkNum << endl;
            }
            else
            {
                cout << "before visit container: " << absMethodObj->dataWrite_->single << std::endl;
                cout << "after visit container: " << absMethodObj->dataWrite_->multi << std::endl;
                cout << "total visit container: " << absMethodObj->dataWrite_->single + absMethodObj->dataWrite_->multi << std::endl;
                cout << "IO in restore: " << absMethodObj->dataWrite_->restoreIOTime.count() << " s " << std::endl;
                cout << "Decode time in restore: " << absMethodObj->dataWrite_->restoreDecodeTime.count() << " s " << std::endl;
                cout << "Decode count in restore: " << absMethodObj->dataWrite_->restoreDecodeCount << endl;
                cout << "decode count / restore chunk: " << (double)absMethodObj->dataWrite_->restoreDecodeCount / absMethodObj->dataWrite_->restoreChunkNum << endl;
            }
        }

        if (collectRestoreDependencyDepth)
        {
            cout << "----------------------restore dependency depth (all backups)-------------------------" << endl;
            cout << "Restored delta chunk occurrences: " << dependencyStatsData->restoreDeltaChunkCount << endl;
            cout << "Base dependencies\tDelta chunk count\tCumulative chunk count\tCDF" << endl;
            uint64_t cumulativeCount = 0;
            for (const auto &[baseCount, chunkCount] :
                 dependencyStatsData->restoreDependencyBaseCountHistogram)
            {
                cumulativeCount += chunkCount;
                const double cdf = dependencyStatsData->restoreDeltaChunkCount > 0
                    ? static_cast<double>(cumulativeCount) / dependencyStatsData->restoreDeltaChunkCount
                    : 0.0;
                cout << baseCount << '\t' << chunkCount << '\t' << cumulativeCount
                     << '\t' << std::fixed << std::setprecision(10) << cdf << std::defaultfloat << endl;
            }
        }

        double overallReadAmplification;
        double overallPhysicalRead;
        double overallLogicalRead;
        std::chrono::duration<double> restoreIoTime;
        std::chrono::duration<double> restoreDecodeTime;
        int restoreDecodeCount;
        double avgDecode;
        if(CmdLine.offlineMethod >= 0)
        {
            overallPhysicalRead = OfflineAbsMethodObj->offline_dataWrite_->physicalReadBytes;
            overallLogicalRead = OfflineAbsMethodObj->offline_dataWrite_->logicalReadBytes;
            overallReadAmplification = overallLogicalRead > 0 ? (double)overallPhysicalRead / overallLogicalRead : 0.0;
            restoreIoTime = OfflineAbsMethodObj->offline_dataWrite_->restoreIOTime;
            restoreDecodeTime = OfflineAbsMethodObj->offline_dataWrite_->restoreDecodeTime;
            restoreDecodeCount = OfflineAbsMethodObj->offline_dataWrite_->restoreDecodeCount;
            avgDecode = (double)OfflineAbsMethodObj->offline_dataWrite_->restoreDecodeCount / OfflineAbsMethodObj->offline_dataWrite_->restoreChunkNum;
        }
        else
        {
            overallPhysicalRead = absMethodObj->dataWrite_->physicalReadBytes;
            overallLogicalRead = absMethodObj->dataWrite_->logicalReadBytes;
            overallReadAmplification = overallLogicalRead > 0 ? (double)overallPhysicalRead / overallLogicalRead : 0.0;
            restoreIoTime = absMethodObj->dataWrite_->restoreIOTime;
            restoreDecodeTime = absMethodObj->dataWrite_->restoreDecodeTime;
            restoreDecodeCount = absMethodObj->dataWrite_->restoreDecodeCount;
            avgDecode = (double)absMethodObj->dataWrite_->restoreDecodeCount / absMethodObj->dataWrite_->restoreChunkNum;
        }

        cout << "----------------------overall-------------------------" << std::endl;
        cout << "Time taken by restoreFile: " << RestoreTimeSum << " s " << std::endl;
        cout << "Avg Restore throughput: " << (double)absMethodObj->logicalchunkSize / RestoreTimeSum / 1024 / 1024 << " MiB/s" << endl;
        cout << "Overall read amplification: " << overallReadAmplification << endl;
        cout << "IO in restore: " << restoreIoTime.count() << " s " << std::endl;
        cout << "Decode time in restore: " << restoreDecodeTime.count() << " s " << std::endl;
        cout << "Decode count in restore: " << restoreDecodeCount << endl;
        cout << "decode count / restore chunk: " << avgDecode << endl;
    }

    cout << "----------------------inline container-------------------------" << std::endl;
    if (absMethodObj && absMethodObj->dataWrite_)
    {
        absMethodObj->dataWrite_->PrintMetrics();
    }
    else
    {
        cout << "inline container dataWrite_ is nullptr!" << std::endl;
    }
    cout << "----------------------offline container-------------------------" << std::endl;
    if (OfflineAbsMethodObj && OfflineAbsMethodObj->offline_dataWrite_)
    {
        OfflineAbsMethodObj->offline_dataWrite_->PrintMetrics();
    }
    else
    {
        cout << "offline container offline_dataWrite_ is nullptr!" << std::endl;
    }

    // clear
    // delete absMethodObj->dataWrite_;
    // delete absMethodObj->rootChunkMap;
    delete chunkerObj;
    delete absMethodObj;
    if (OfflineAbsMethodObj)
        delete OfflineAbsMethodObj;
    return 0;
}
