#include "../../include/datawrite.h"

dataWrite::dataWrite()
{
    // MQ = new MessageQueue<Container_t>(32);
    MultiHeaderBuffer = (uint8_t *)malloc(16 * 512);
    curContainer.size = 0;
    curContainer.containerID = 0;
    curContainer.chunkNum = 0;
    containerCache = new ReadCache();
    // restore
    normalSize = CalNormalSize(minChunkSize, avgChunkSize, maxChunkSize);
    bits = (uint32_t)round(log2(static_cast<double>(avgChunkSize)));
    maskS = GenerateFastCDCMask(bits + 1);
    maskL = GenerateFastCDCMask(bits - 1);
    lz4SafeChunkBuffer = (uint8_t *)malloc(CONTAINER_MAX_SIZE * sizeof(uint8_t));
    CombinedBuffer = (uint8_t *)malloc(CONTAINER_MAX_SIZE * sizeof(uint8_t));
}
dataWrite::~dataWrite()
{
    free(MultiHeaderBuffer);
    delete containerCache;
    free(lz4SafeChunkBuffer);
    free(CombinedBuffer);
}

void dataWrite::SetPreviousGenerationSource(dataWrite *source, uint64_t boundary)
{
    previousGenerationSource_ = source;
    previousGenerationBoundary_ = 0;
    previousGenerationMaterialized_.clear();

    if (source == nullptr || boundary == 0)
        return;

    const uint64_t available = std::min<uint64_t>(boundary, source->chunklist.size());
    // Preserve the old tree metadata even when the corresponding payload has
    // not yet been copied.  A later group may legitimately reference it.
    chunklist.assign(source->chunklist.begin(), source->chunklist.begin() + available);
    previousGenerationBoundary_ = available;
    previousGenerationMaterialized_.assign(available, 0);
}

void dataWrite::ReusePreviousGeneration(dataWrite *source, uint64_t boundary)
{
    SetPreviousGenerationSource(source, boundary);
    if (previousGenerationBoundary_ == 0)
        return;

    // All inherited metadata points at the same container directory, so it
    // is already readable by this writer and must not fall back to `source`.
    previousGenerationSource_ = nullptr;
    previousGenerationMaterialized_.assign(previousGenerationBoundary_, 1);
    containerNum = source->containerNum + 1;
    curContainer.containerID = containerNum;
}
void dataWrite::PrintBinaryArray(const uint8_t *buffer, size_t buffer_size)
{
    for (size_t i = 0; i < buffer_size; i++)
    {
        fprintf(stdout, "%02x", buffer[i]);
    }
    fprintf(stdout, "\n");
    return;
}
void dataWrite::writing()
{
    while (true)
    {
        if (recieveQueue->done_ && recieveQueue->IsEmpty())
        {
            cout << "writing end" << endl;
            recieveQueue->done_ = false;
            break;
        }
        Chunk_t chunk;
        if (recieveQueue->Pop(chunk))
        {
            // cout << "writing if start" << endl;
            int tmpSize = 0;
            if (chunk.deltaFlag == NO_DELTA)
                tmpSize = chunk.chunkSize;
            else
                tmpSize = chunk.saveSize;
            // cout << "flag is " << static_cast<int>(chunk.deltaFlag) << endl;
            chunkNum++;
            containerSize += chunk.saveSize;
            curContainer.chunkNum++;

            if (curContainer.size + tmpSize > CONTAINER_MAX_SIZE)
            {
                // TODO put into MQ
                // cout << " curContainer.chunkNum is" << curContainer.chunkNum << " curContainer.containerID is " << curContainer.containerID << endl;
                startTime = std::chrono::high_resolution_clock::now();
                // cout << "push container " << containerNum << " into MQ" << endl;
                // cout << "cur container size is " << curContainer.size << endl;
                // MQ->Push(curContainer);
                string fileName = containerName + to_string(curContainer.containerID);
                ofstream outfile(fileName);
                if (outfile.is_open())
                {
                    // cout << "write id is " << tmpContainer.containerID << " size is " << tmpContainer.size << endl;
                    outfile.write(reinterpret_cast<const char *>(&curContainer.size), sizeof(curContainer.size));

                    outfile.write(reinterpret_cast<const char *>(curContainer.data), curContainer.size);
                    // outfile.write(reinterpret_cast<const char *>(&tmpContainer.size), sizeof(tmpContainer.size));
                    // outfile << tmpContainer.data;
                    outfile.close();
                    // cout << "write done" << endl;
                }
                else
                {
                    cout << "open file failed" << endl;
                }

                // sleep(1);
                containerNum++;
                containerSize = 0;
                curOffset = 0;
                curContainer.size = 0;
                curContainer.containerID = containerNum;
                curContainer.chunkNum = 0;
                endTime = std::chrono::high_resolution_clock::now();
                writeIOTime += (endTime - startTime);
            }
            // TODO: put chunk into container
            chunk.containerID = containerNum;
            chunk.offset = curOffset;
            // cout << " curContainer.size is " << curContainer.size << " tmpSize is " << tmpSize << " offset is " << curOffset << endl;
            curContainer.size += tmpSize;
            // cout<< "tmp size is " << tmpSize << " curoffset is " << curOffset<<endl;
            memcpy(curContainer.data + curOffset, chunk.chunkPtr, tmpSize);
            curOffset += tmpSize;
            // cout << "free chunk " << endl;
            if (chunk.loadFromDisk)
            {
                free(chunk.chunkPtr);
                chunk.chunkPtr = nullptr;
            }
            // cout << "free chunk done" << endl;

            // chunkprint(chunk); //debug
            // std::lock_guard<std::mutex> lock(mtx);
            // chunklist.push_back(chunk);
            // cout << "dataWrite entry id is  " << chunklist[chunk.chunkID].chunkID << endl;
            // cout << "writing start if end" << endl;
        }
    }
}
bool dataWrite::Chunk_Insert(Chunk_t chunk)
{
    int tmpSize = 0;
    if (chunk.deltaFlag == NO_DELTA)
        tmpSize = chunk.chunkSize;
    else
        tmpSize = chunk.saveSize;
    // cout << "flag is " << static_cast<int>(chunk.deltaFlag) << endl;
    chunkNum++;
    containerSize += chunk.saveSize;
    curContainer.chunkNum++;
    if (curContainer.size + tmpSize > CONTAINER_MAX_SIZE)
    {
        // TODO put into MQ
        // cout << " curContainer.chunkNum is" << curContainer.chunkNum << " curContainer.containerId is " << curContainer.containerID << endl;
        startTime = std::chrono::high_resolution_clock::now();
        // cout << "push container " << containerNum << " into MQ" << endl;
        // cout << "cur container size is " << curContainer.size << endl;
        // MQ->Push(curContainer);
        string fileName = containerName + to_string(curContainer.containerID);
        ofstream outfile(fileName, std::ios::binary);
        if (outfile.is_open())
        {
            // cout << "write id is " << tmpContainer.containerId << " size is " << tmpContainer.size << endl;
            outfile.write(reinterpret_cast<const char *>(&curContainer.size), sizeof(curContainer.size));

            outfile.write(reinterpret_cast<const char *>(curContainer.data), curContainer.size);
            // outfile.write(reinterpret_cast<const char *>(&tmpContainer.size), sizeof(tmpContainer.size));
            // outfile << tmpContainer.data;
            outfile.close();
            // cout << "write done" << endl;
        }
        else
        {
            cout << "open file failed" << endl;
        }

        // sleep(1);
        containerNum++;
        containerSize = 0;
        curOffset = 0;
        curContainer.size = 0;
        curContainer.containerID = containerNum;
        curContainer.chunkNum = 0;
        endTime = std::chrono::high_resolution_clock::now();
        writeIOTime += (endTime - startTime);
    }
    // TODO: put chunk into container
    chunk.containerID = containerNum;
    chunk.offset = curOffset;
    // cout << " curContainer.size is " << curContainer.size << " tmpSize is " << tmpSize << " offset is " << curOffset << endl;
    curContainer.size += tmpSize;
    // cout<< "tmp size is " << tmpSize << " curoffset is " << curOffset<<endl;
    memcpy(curContainer.data + curOffset, chunk.chunkPtr, tmpSize);
    curOffset += tmpSize;
    // cout << "free chunk " << endl;
    if (chunk.loadFromDisk)
    {
        free(chunk.chunkPtr);
        chunk.chunkPtr = nullptr;
    } // cout << "free chunk done" << endl;

    // chunklist.push_back(chunk);
    if (chunk.chunkID >= chunklist.size())
    {
        chunklist.resize(chunk.chunkID + 1);
    }
    chunklist[chunk.chunkID] = chunk;
    if (chunk.chunkID < previousGenerationMaterialized_.size())
        previousGenerationMaterialized_[chunk.chunkID] = 1;
    // cout << "chunkset entry id is  " << chunklist[chunk.chunkid].chunkid << endl;
    return true;
}
// lz4 compress insert
bool dataWrite::Chunk_Insert(Chunk_t chunk, uint8_t *lz4Buffer)
{
    int tmpSize = 0;
    tmpSize = chunk.saveSize;
    // cout << "flag is " << static_cast<int>(chunk.deltaFlag) << endl;
    chunkNum++;
    containerSize += chunk.saveSize;
    curContainer.chunkNum++;

    if (curContainer.size + tmpSize > CONTAINER_MAX_SIZE)
    {
        // TODO put into MQ
        // cout << " curContainer.chunkNum is" << curContainer.chunkNum << " curContainer.containerId is " << curContainer.containerID << endl;
        startTime = std::chrono::high_resolution_clock::now();

        string fileName = containerName + to_string(curContainer.containerID);
        ofstream outfile(fileName, std::ios::binary);
        if (outfile.is_open())
        {
            // cout << "write id is " << tmpContainer.containerId << " size is " << tmpContainer.size << endl;
            outfile.write(reinterpret_cast<const char *>(&curContainer.size), sizeof(curContainer.size));

            outfile.write(reinterpret_cast<const char *>(curContainer.data), curContainer.size);
            // outfile.write(reinterpret_cast<const char *>(&tmpContainer.size), sizeof(tmpContainer.size));
            // outfile << tmpContainer.data;
            outfile.close();
            // cout << "write done" << endl;
        }
        else
        {
            cout << "open file failed" << endl;
        }

        // sleep(1);
        containerNum++;
        containerSize = 0;
        curOffset = 0;
        curContainer.size = 0;
        curContainer.containerID = containerNum;
        curContainer.chunkNum = 0;
        endTime = std::chrono::high_resolution_clock::now();
        writeIOTime += (endTime - startTime);
    }
    // TODO: put chunk into container
    chunk.containerID = containerNum;
    chunk.offset = curOffset;
    // cout << " curContainer.size is " << curContainer.size << " tmpSize is " << tmpSize << " offset is " << curOffset << endl;
    curContainer.size += tmpSize;

    memcpy(curContainer.data + curOffset, lz4Buffer, tmpSize);
    curOffset += tmpSize;
    // cout << "free chunk " << endl;
    if (chunk.loadFromDisk)
    {
        free(chunk.chunkPtr);
        chunk.chunkPtr = nullptr;
    }
    // cout << "free chunk done" << endl;

    // chunklist.push_back(chunk);
    if (chunk.chunkID >= chunklist.size())
    {
        chunklist.resize(chunk.chunkID + 1);
    }
    chunklist[chunk.chunkID] = chunk;
    if (chunk.chunkID < previousGenerationMaterialized_.size())
        previousGenerationMaterialized_[chunk.chunkID] = 1;
    // cout << "chunkset entry id is  " << chunklist[chunk.chunkid].chunkid << endl;
    return true;
}

bool dataWrite::Stage_Chunk(Chunk_t chunk, const uint8_t *payload)
{
    const size_t storedSize =
        chunk.deltaFlag == NO_LZ4 ? chunk.chunkSize : chunk.saveSize;
    if (payload == nullptr || storedSize == 0)
        return false;

    stagedChunkPayloads[chunk.chunkID] =
        vector<uint8_t>(payload, payload + storedSize);
    if (chunk.loadFromDisk && chunk.chunkPtr != nullptr)
        free(chunk.chunkPtr);
    chunk.chunkPtr = nullptr;
    chunk.loadFromDisk = false;

    if (chunk.chunkID < previousGenerationMaterialized_.size() &&
        !previousGenerationMaterialized_[chunk.chunkID])
    {
        // Tree adaptation may already have changed metadata for an old chunk
        // while its group is waiting to be rewritten.  Keep those fields,
        // while retaining the source chunk's payload attributes.
        const Chunk_t &existing = chunklist[chunk.chunkID];
        chunk.FirstChildID = existing.FirstChildID;
        chunk.FirstBroID = existing.FirstBroID;
        chunk.BeforeFit = existing.BeforeFit;
        chunk.HitCount = existing.HitCount;
    }

    if (chunk.chunkID >= chunklist.size())
        chunklist.resize(chunk.chunkID + 1);
    chunklist[chunk.chunkID] = chunk;
    return true;
}

bool dataWrite::Commit_Staged_Chunks(const vector<uint64_t> &chunkIDs)
{
    for (uint64_t chunkID : chunkIDs)
    {
        auto payloadIt = stagedChunkPayloads.find(chunkID);
        if (payloadIt == stagedChunkPayloads.end() || chunkID >= chunklist.size())
            return false;

        Chunk_t chunk = chunklist[chunkID];
        const vector<uint8_t> &payload = payloadIt->second;
        bool inserted = false;
        if (chunk.deltaFlag == NO_DELTA)
        {
            // The LZ4 overload copies from payload directly and does not own
            // chunk.chunkPtr.
            inserted = Chunk_Insert(chunk, const_cast<uint8_t *>(payload.data()));
        }
        else
        {
            chunk.chunkPtr = static_cast<uint8_t *>(malloc(payload.size()));
            if (chunk.chunkPtr == nullptr)
                return false;
            memcpy(chunk.chunkPtr, payload.data(), payload.size());
            chunk.loadFromDisk = true;
            inserted = Chunk_Insert(chunk);
        }
        if (!inserted)
            return false;
        stagedChunkPayloads.erase(payloadIt);
    }
    return true;
}

bool dataWrite::Append_Replacement_Chunk(Chunk_t replacement, const uint8_t *payload)
{
    if (payload == nullptr || replacement.chunkID >= chunklist.size())
        return false;

    const uint64_t storedSize = replacement.deltaFlag == NO_LZ4
        ? replacement.chunkSize : replacement.saveSize;
    if (storedSize == 0)
        return false;

    replacement.chunkPtr = static_cast<uint8_t *>(malloc(storedSize));
    if (replacement.chunkPtr == nullptr)
        return false;
    memcpy(replacement.chunkPtr, payload, storedSize);
    replacement.loadFromDisk = true;

    // Chunk_Insert appends the new representation and updates the chunk's
    // active location. The old bytes remain unreachable in their container.
    return Chunk_Insert(replacement);
}

void dataWrite::restoreHeaderFile(string fileName)
{
    string name;
    size_t pos = fileName.find_last_of('/');
    if (pos != std::string::npos)
    {
        name = fileName.substr(pos + 1);
    }
    else
    {
        name = fileName;
    }
    string writePath = "./restoreFile/" + name;
    // cout << chunkSet_.size() << endl;
    cout << "write path is " << writePath << endl;
    ofstream outFile(writePath);

    // but why i haven't to use C++
    auto tmpHeaderRecipe = RecipeMap_header[fileName];
    Recipe_Header_t *HeaderP = tmpHeaderRecipe.data();
    Recipe_Header_t *HeaderEnd = tmpHeaderRecipe.data() + tmpHeaderRecipe.size();

    auto tmpRecipe = RecipeMap[fileName];
    Recipe_t *DataP = tmpRecipe.data();
    Recipe_t *DataEnd = tmpRecipe.data() + tmpRecipe.size();

    // HeaderP arrive the end &DataP arrive the end& HeaderBuffer is empty;
    while (HeaderP != HeaderEnd || DataP != DataEnd || MultiHeaderChunkSize != MultiHeaderOffset)
    {
        // Supplement MultiHeaderBuffer
        if (MultiHeaderChunkSize == MultiHeaderOffset && HeaderP != HeaderEnd)
        {
            Chunk_t tmpChunkInfo = Get_Chunk_Info(*HeaderP++);
            // reset MultiHeaderSize and offset
            MultiHeaderChunkSize = tmpChunkInfo.chunkSize;
            MultiHeaderOffset = 0;
            if (tmpChunkInfo.deltaFlag == NO_DELTA || tmpChunkInfo.deltaFlag == NO_LZ4)
            {
                memcpy(MultiHeaderBuffer, tmpChunkInfo.chunkPtr, tmpChunkInfo.chunkSize);
            }
            else
            {
                auto baseChunkInfo = Get_Chunk_Info(tmpChunkInfo.basechunkID);
                uint64_t recSize = 0;
                auto chunk_ptr = xd3_decode(tmpChunkInfo.chunkPtr, tmpChunkInfo.saveSize, baseChunkInfo.chunkPtr, baseChunkInfo.chunkSize, &recSize);
                memcpy(MultiHeaderBuffer, chunk_ptr, tmpChunkInfo.chunkSize);

                if (baseChunkInfo.loadFromDisk)
                    free(baseChunkInfo.chunkPtr);
                if (chunk_ptr != nullptr)
                {
                    free(chunk_ptr);
                    chunk_ptr = nullptr;
                }
            }
            if (tmpChunkInfo.loadFromDisk)
                free(tmpChunkInfo.chunkPtr);
        }

        Next_Chunk_Type = FILE_HEADER;
        uint64_t cp = CutPointTarFast(MultiHeaderBuffer + MultiHeaderOffset, MultiHeaderChunkSize - MultiHeaderOffset);
        // change Next_Chunk_Type and Next_Chunk_Size

        outFile.write((char *)MultiHeaderBuffer + MultiHeaderOffset, HeaderSize);
        MultiHeaderOffset += HeaderSize;
        if (Next_Chunk_Size == 0)
            continue;
        if (Next_Chunk_Type == FILE_CHUNK && DataP != DataEnd)
        {
            Chunk_t tmpChunkInfo = Get_Chunk_Info(*DataP++);
            if (tmpChunkInfo.chunkSize - Next_Chunk_Size >= 512)
            {
                cout << " chunkSize is " << tmpChunkInfo.chunkSize << " Next_Chunk_Size is " << Next_Chunk_Size << endl;
            }
            if (tmpChunkInfo.deltaFlag == NO_DELTA || tmpChunkInfo.deltaFlag == NO_LZ4)
            {
                outFile.write((char *)tmpChunkInfo.chunkPtr, tmpChunkInfo.chunkSize);
            }
            else
            {
                auto baseChunkInfo = Get_Chunk_Info(tmpChunkInfo.basechunkID);
                uint64_t recSize = 0;
                auto chunk_ptr = xd3_decode(tmpChunkInfo.chunkPtr, tmpChunkInfo.saveSize, baseChunkInfo.chunkPtr, baseChunkInfo.chunkSize, &recSize);
                outFile.write((char *)chunk_ptr, tmpChunkInfo.chunkSize);

                if (baseChunkInfo.loadFromDisk)
                    free(baseChunkInfo.chunkPtr);
                if (chunk_ptr != nullptr)
                {
                    free(chunk_ptr);
                    chunk_ptr = nullptr;
                }
            }
            if (tmpChunkInfo.loadFromDisk)
                free(tmpChunkInfo.chunkPtr);
        }

        if (Next_Chunk_Type == BIG_CHUNK && DataP != DataEnd)
        {
            uint64_t BigChunkSize = Big_Chunk_Size;
            while (BigChunkSize)
            {
                Chunk_t tmpChunkInfo = Get_Chunk_Info(*DataP++);
                if (tmpChunkInfo.deltaFlag == NO_DELTA || tmpChunkInfo.deltaFlag == NO_LZ4)
                {
                    outFile.write((char *)tmpChunkInfo.chunkPtr, tmpChunkInfo.chunkSize);
                }
                else
                {
                    auto baseChunkInfo = Get_Chunk_Info(tmpChunkInfo.basechunkID);
                    uint64_t recSize = 0;
                    auto chunk_ptr = xd3_decode(tmpChunkInfo.chunkPtr, tmpChunkInfo.saveSize, baseChunkInfo.chunkPtr, baseChunkInfo.chunkSize, &recSize);
                    outFile.write((char *)chunk_ptr, tmpChunkInfo.chunkSize);

                    if (baseChunkInfo.loadFromDisk)
                        free(baseChunkInfo.chunkPtr);
                    if (chunk_ptr != nullptr)
                    {
                        free(chunk_ptr);
                        chunk_ptr = nullptr;
                    }
                }
                BigChunkSize -= tmpChunkInfo.chunkSize;
                if (tmpChunkInfo.loadFromDisk)
                    free(tmpChunkInfo.chunkPtr);
            }
        }
    }
    Next_Chunk_Type = FILE_HEADER;
    outFile.close();
    return;
}

void dataWrite::restoreFile(string fileName)
{
    string name;
    size_t pos = fileName.find_last_of('/');
    if (pos != std::string::npos)
    {
        name = fileName.substr(pos + 1);
    }
    else
    {
        name = fileName;
    }
    string writePath = "./restoreFile/" + name;
    // cout << chunkSet_.size() << endl;
    cout << "write path is " << writePath << endl;
    ofstream outFile(writePath, std::ios_base::binary);

    auto tmpRecipe = RecipeMap[fileName];
    for (auto recipe : tmpRecipe)
    {
        Chunk_t tmpChunkInfo = Get_Chunk_MetaInfo(recipe);
        // Chunk_t tmpChunkInfo = Get_Chunk_Info(recipe);
        if (tmpChunkInfo.deltaFlag == NO_DELTA || tmpChunkInfo.deltaFlag == NO_LZ4)
        {
            auto ioStart = std::chrono::high_resolution_clock::now();
            Chunk_t tmpChunkInfo = Get_Chunk_Info(recipe);
            auto ioEnd = std::chrono::high_resolution_clock::now();
            restoreIOTime += (ioEnd - ioStart);

            if (chunklist[recipe].containerID != prevContainerID)
                single++;
            prevContainerID = chunklist[recipe].containerID;

            outFile.write((char *)tmpChunkInfo.chunkPtr, tmpChunkInfo.chunkSize);
            if (tmpChunkInfo.loadFromDisk)
                free(tmpChunkInfo.chunkPtr);
        }
        else
        {
            // auto baseChunkInfo = Get_Chunk_Info(tmpChunkInfo.basechunkID);
            // uint64_t recSize = 0;
            // auto chunk_ptr = xd3_decode(tmpChunkInfo.chunkPtr, tmpChunkInfo.saveSize, baseChunkInfo.chunkPtr, baseChunkInfo.chunkSize, &recSize);

            auto chunk = xd3_recursive_restore_offline_time(tmpChunkInfo.chunkID);
            outFile.write((char *)chunk.chunkPtr, tmpChunkInfo.chunkSize);

            // if (chunk.chunkPtr != nullptr)
            // {
            //     free(chunk.chunkPtr);
            //     chunk.chunkPtr = nullptr;
            // }
        }
        logicalReadBytes += tmpChunkInfo.saveSize;
        restoreChunkNum++;
    }

    outFile.close();
    return;
}

// persistent version
void dataWrite::MTar2Tar(string fileName)
{
    // 设置路径
    std::string name = fileName.substr(fileName.find_last_of('/') + 1); // 提取文件名
    std::string mTarPath = "./restoreFile/" + name;                     // 保留 .m 后缀

    // 生成 tarPath，去掉 .m 后缀
    std::string tarPath = "./mtarRestore/" + name.substr(0, name.size() - 2);

    std::ifstream mTarFile(mTarPath, std::ios::binary);
    if (!mTarFile.is_open())
    {
        std::cerr << "无法打开MTar文件: " << mTarPath << std::endl;
        return;
    }

    // 读取 data blocks 聚合体的长度（使用 uint64_t 类型）
    uint64_t dataBlocksSize = 0;
    mTarFile.read(reinterpret_cast<char *>(&dataBlocksSize), sizeof(dataBlocksSize));
    if (!mTarFile.good())
    {
        std::cerr << "读取 data blocks 聚合体长度失败" << std::endl;
        mTarFile.close();
        return;
    }
    // cerr << "dataBlocksSize is " << dataBlocksSize << endl;
    //  记录数据块的起始位置
    std::streampos dataBlocksStart = mTarFile.tellg();

    // 获取文件总大小
    mTarFile.seekg(0, std::ios::end);
    uint64_t fileSize = static_cast<uint64_t>(mTarFile.tellg());
    uint64_t headerBlocksSize = fileSize - sizeof(dataBlocksSize) - dataBlocksSize; // 计算 header blocks 聚合体长度

    // 记录头块的起始位置
    std::streampos headerBlocksStart = dataBlocksStart + static_cast<std::streamoff>(dataBlocksSize);

    // 准备写入新的 Tar 文件
    std::ofstream tarFile(tarPath, std::ios::binary);
    if (!tarFile.is_open())
    {
        std::cerr << "无法创建 Tar 文件: " << tarPath << std::endl;
        mTarFile.close();
        return;
    }

    // 写入 Tar 文件需要处理的数据
    // 首先，需要读取所有 header blocks 并按需处理

    // 重置文件读取位置至 headerBlocksStart
    mTarFile.seekg(headerBlocksStart, std::ios::beg);

    // Add buffer for long filename
    char longFilename[512] = {0};
    bool hasLongFilename = false;

    // 维护一个全局的数据偏移量
    uint64_t dataOffset = 0;

    // 读取并处理 header blocks
    for (uint64_t i = 0; i < headerBlocksSize; i += 512)
    {
        // 读取一个 header block
        mTarFile.seekg(headerBlocksStart + static_cast<std::streamoff>(i), std::ios::beg);
        char headerBlock[512];
        mTarFile.read(headerBlock, 512);
        if (!mTarFile.good())
        {
            std::cerr << "读取 header block 失败" << std::endl;
            break;
        }

        // 写入 header block 到 Tar 文件
        tarFile.write(headerBlock, 512);

        // 检查文件类型
        char fileType = headerBlock[156];
        // cerr << "fileType is " << fileType << endl;
        // Handle long filename header
        if (fileType == GNUTYPE_LONGNAME || fileType == 'x') // GNUTYPE_LONGNAME 可能是 'L'
        {
            // 解析长文件名的大小
            // cout << "long name " << endl;
            char sizeStr[12];
            memcpy(sizeStr, &headerBlock[124], 12);
            sizeStr[11] = '\0';

            uint64_t nameSize = 0;
            for (int j = 0; j < 11; ++j)
            {
                if (sizeStr[j] == ' ')
                    break;
                nameSize = nameSize * 8 + (sizeStr[j] - '0');
            }

            if (nameSize > 0 && nameSize < 512)
            {
                // 计算需要读取的块数
                size_t nameBlocksNeeded = (nameSize + 511) / 512;
                char tmp[nameBlocksNeeded * 512];
                std::streampos dataPos = dataBlocksStart + static_cast<std::streamoff>(dataOffset);
                mTarFile.seekg(dataPos, std::ios::beg);
                mTarFile.read(tmp, nameBlocksNeeded * 512);

                tarFile.write(tmp, nameBlocksNeeded * 512);
                dataOffset += nameBlocksNeeded * 512;
            }
            continue;
        }

        // 只处理常规文件的数据块 || fileType == '0' 或其它表示常规文件的类型
        if (fileType == REGTYPE) // REGTYPE 可能为 '0' 或 '\0'
        {
            // 解析文件大小
            char sizeStr[12];
            memcpy(sizeStr, &headerBlock[124], 12);
            sizeStr[11] = '\0';

            uint64_t fileSize_ = 0;
            for (int j = 0; j < 11; ++j)
            {
                if (sizeStr[j] == ' ')
                    break;
                fileSize_ = fileSize_ * 8 + (sizeStr[j] - '0');
            }

            if (fileSize_ > 0)
            {
                // 计算总数据块的偏移量
                // dataBlocksStart 是数据块区域的起始位置
                // dataOffset 是当前文件的数据偏移量（以字节为单位）

                std::streampos dataPos = dataBlocksStart + static_cast<std::streamoff>(dataOffset);
                mTarFile.seekg(dataPos, std::ios::beg);
                if (!mTarFile.good())
                {
                    std::cerr << "定位数据块失败" << std::endl;
                    break;
                }

                // 读取并写入文件数据
                uint64_t bytesRemaining = fileSize_;
                const size_t bufferSize = 4096;
                std::vector<char> buffer(std::min(bufferSize, static_cast<size_t>(bytesRemaining)), 0);

                while (bytesRemaining > 0)
                {
                    size_t bytesToRead = static_cast<size_t>(std::min<uint64_t>(buffer.size(), bytesRemaining));
                    mTarFile.read(buffer.data(), bytesToRead);
                    if (!mTarFile.good())
                    {
                        std::cerr << "读取文件数据失败" << std::endl;
                        break;
                    }

                    tarFile.write(buffer.data(), bytesToRead);
                    bytesRemaining -= bytesToRead;
                }

                // 跳过数据块的填充部分
                uint64_t padding = (512 - (fileSize_ % 512)) % 512;
                if (padding > 0)
                {
                    char padBuffer[512] = {0};
                    // Write padding to tar file
                    tarFile.write(padBuffer, padding);
                }

                // 更新数据偏移量
                dataOffset += fileSize_ + padding;
                // cerr << "dataOffset is " << dataOffset << endl;
            }
        }
        // 对于目录、符号链接等其他类型，不需要处理数据块
    }
    // 关闭文件
    mTarFile.close();
    tarFile.close();

    std::cout << "成功将 MTar 文件恢复为 Tar 文件: " << tarPath << std::endl;
}

Chunk_t dataWrite::Get_Chunk_Info(int id)
{
    if (previousGenerationSource_ != nullptr && id >= 0 &&
        static_cast<uint64_t>(id) < previousGenerationBoundary_ &&
        !previousGenerationMaterialized_[id])
    {
        return previousGenerationSource_->Get_Chunk_Info(id);
    }

    if (auto stagedIt = stagedChunkPayloads.find(id);
        stagedIt != stagedChunkPayloads.end())
    {
        Chunk_t stagedChunk = chunklist[id];
        const vector<uint8_t> &payload = stagedIt->second;
        stagedChunk.chunkPtr = nullptr;
        stagedChunk.loadFromDisk = true;
        if (stagedChunk.deltaFlag == NO_DELTA)
        {
            stagedChunk.chunkPtr = static_cast<uint8_t *>(malloc(stagedChunk.chunkSize));
            if (stagedChunk.chunkPtr == nullptr)
                return stagedChunk;
            const int decoded = LZ4_decompress_safe(
                reinterpret_cast<const char *>(payload.data()),
                reinterpret_cast<char *>(stagedChunk.chunkPtr),
                payload.size(), stagedChunk.chunkSize);
            if (decoded != static_cast<int>(stagedChunk.chunkSize))
            {
                free(stagedChunk.chunkPtr);
                stagedChunk.chunkPtr = nullptr;
            }
        }
        else
        {
            const size_t storedSize = stagedChunk.deltaFlag == NO_LZ4
                ? stagedChunk.chunkSize : stagedChunk.saveSize;
            stagedChunk.chunkPtr = static_cast<uint8_t *>(malloc(storedSize));
            if (stagedChunk.chunkPtr != nullptr)
                memcpy(stagedChunk.chunkPtr, payload.data(), storedSize);
        }
        return stagedChunk;
    }

    // TODO: cache read container
    // cout << "chunk list size is " << chunklist.size() << endl;
    int tmpSize = 0;
    if (chunklist[id].deltaFlag == NO_DELTA)
        tmpSize = chunklist[id].chunkSize;
    else
        tmpSize = chunklist[id].saveSize;

    string tmpContainerIDcontainerID = to_string(chunklist[id].containerID);
    bool cacheHitResult = containerCache->ExistsInCache(tmpContainerIDcontainerID);
    // TODO: if cache hit read from cache

    if (cacheHitResult)
    {

        chunklist[id].loadFromDisk = false;
        startTime = std::chrono::high_resolution_clock::now();
        uint8_t *tmpContainerData = containerCache->ReadFromCache(tmpContainerIDcontainerID);

        if (chunklist[id].deltaFlag == NO_LZ4)
            chunklist[id].chunkPtr = tmpContainerData + chunklist[id].offset;
        else if (chunklist[id].deltaFlag == NO_DELTA)
        {
            // base chunk & lz4 compress
            int decompressedSize = LZ4_decompress_safe((char *)(tmpContainerData + chunklist[id].offset), (char *)lz4SafeChunkBuffer, chunklist[id].saveSize, CONTAINER_MAX_SIZE);
            chunklist[id].chunkPtr = (uint8_t *)malloc(chunklist[id].chunkSize);
            memcpy(chunklist[id].chunkPtr, lz4SafeChunkBuffer, chunklist[id].chunkSize);
            chunklist[id].loadFromDisk = true;
        }
        else
        {
            // delta chunk & No decode
            chunklist[id].chunkPtr = tmpContainerData + chunklist[id].offset;
        }
        cacheHitTimes++;
        endTime = std::chrono::high_resolution_clock::now();
        readCacheTime += (endTime - startTime);
    }
    // TODO: if cache miss, read from file
    else if (chunklist[id].containerID != containerNum)
    {
        if (chunklist[id].deltaFlag == NO_DELTA)
            chunklist[id].chunkPtr = (uint8_t *)malloc(chunklist[id].chunkSize);
        else if (chunklist[id].deltaFlag == NO_LZ4)
            chunklist[id].chunkPtr = (uint8_t *)malloc(chunklist[id].chunkSize);
        else
        {
            chunklist[id].chunkPtr = (uint8_t *)malloc(chunklist[id].saveSize);
        }
        startTime = std::chrono::high_resolution_clock::now();
        string fileName = containerName + tmpContainerIDcontainerID;
        // cout << fileName << endl;
        ifstream infile(fileName, ios::binary);
        if (infile.is_open())
        {
            uint64_t size;
            infile.read((char *)&size, sizeof(uint64_t));

            physicalReadBytes += sizeof(uint64_t) + size;

            //     Allocate memory for the container
            string container;
            container.assign(size, 0);

            // Read the entire container
            infile.read((char *)container.c_str(), size);

            if (chunklist[id].deltaFlag == NO_LZ4)
                memcpy(chunklist[id].chunkPtr, (uint8_t *)(container.c_str() + chunklist[id].offset), chunklist[id].chunkSize);
            else if (chunklist[id].deltaFlag == NO_DELTA)
            {
                // base chunk & lz4 compress
                int decompressedSize = LZ4_decompress_safe((char *)(container.c_str() + chunklist[id].offset), (char *)lz4SafeChunkBuffer, chunklist[id].saveSize, CONTAINER_MAX_SIZE);
                memcpy(chunklist[id].chunkPtr, lz4SafeChunkBuffer, chunklist[id].chunkSize);
            }
            else
            {
                // delta chunk & No decode
                memcpy(chunklist[id].chunkPtr, (uint8_t *)(container.c_str() + chunklist[id].offset), chunklist[id].saveSize);
            }

            // Add the container to the cache
            startTime2 = std::chrono::high_resolution_clock::now();
            containerCache->InsertToCache(tmpContainerIDcontainerID, (uint8_t *)container.c_str(), size);
            endTime2 = std::chrono::high_resolution_clock::now();
            UpdateCacheTime += (endTime2 - startTime2);
            infile.close();
            // sleep(0.5);
        }
        endTime = std::chrono::high_resolution_clock::now();
        readIOTime += (endTime - startTime);
        loadContainerTimes++;
        chunklist[id].loadFromDisk = true;
        // cout << "read from disk and size is " << chunklist[id].chunkSize << endl;
    }
    else
    {
        chunklist[id].loadFromDisk = false;
        if (chunklist[id].containerID == containerNum)
        {

            if (chunklist[id].deltaFlag != NO_DELTA)
                chunklist[id].chunkPtr = curContainer.data + chunklist[id].offset;
            else
            {
                // base chunk & lz4 compress
                int decompressedSize = LZ4_decompress_safe((char *)(curContainer.data + chunklist[id].offset), (char *)lz4SafeChunkBuffer, chunklist[id].saveSize, CONTAINER_MAX_SIZE);
                chunklist[id].chunkPtr = (uint8_t *)malloc(chunklist[id].chunkSize);
                memcpy(chunklist[id].chunkPtr, lz4SafeChunkBuffer, chunklist[id].chunkSize);
                chunklist[id].loadFromDisk = true;
            }
        }
        else
        {
            cout << "open file failed" << endl;
        }
    }
    // logicalReadBytes += chunklist[id].saveSize;

    return chunklist[id];
}

Chunk_t dataWrite::Get_Chunk_Stored_Info(int id)
{
    if (previousGenerationSource_ != nullptr && id >= 0 &&
        static_cast<uint64_t>(id) < previousGenerationBoundary_ &&
        !previousGenerationMaterialized_[id])
    {
        return previousGenerationSource_->Get_Chunk_Stored_Info(id);
    }
    Chunk_t storedChunk = Get_Chunk_MetaInfo(id);
    const size_t storedSize = storedChunk.deltaFlag == NO_LZ4
        ? storedChunk.chunkSize : storedChunk.saveSize;
    storedChunk.chunkPtr = static_cast<uint8_t *>(malloc(storedSize));
    storedChunk.loadFromDisk = true;
    if (storedChunk.chunkPtr == nullptr)
        return storedChunk;

    if (auto stagedIt = stagedChunkPayloads.find(id); stagedIt != stagedChunkPayloads.end())
    {
        memcpy(storedChunk.chunkPtr, stagedIt->second.data(), storedSize);
        return storedChunk;
    }

    if (storedChunk.containerID == containerNum)
    {
        memcpy(storedChunk.chunkPtr, curContainer.data + storedChunk.offset, storedSize);
        return storedChunk;
    }

    const string fileName = containerName + to_string(storedChunk.containerID);
    ifstream infile(fileName, ios::binary);
    if (!infile.is_open())
    {
        cerr << "failed to open stored chunk container: " << fileName << endl;
        free(storedChunk.chunkPtr);
        storedChunk.chunkPtr = nullptr;
        return storedChunk;
    }

    infile.seekg(sizeof(uint64_t) + storedChunk.offset, ios::beg);
    infile.read(reinterpret_cast<char *>(storedChunk.chunkPtr), storedSize);
    if (!infile)
    {
        cerr << "failed to read stored chunk " << id << " from " << fileName << endl;
        free(storedChunk.chunkPtr);
        storedChunk.chunkPtr = nullptr;
    }
    return storedChunk;
}

bool dataWrite::Recipe_Insert(uint64_t chunkID)
{
    RecipeMap[filename].push_back(chunkID);
    return true;
}

bool dataWrite::PrintChunkLiveness(const dataWrite &activeStorage,
                                  const vector<string> &backupNames, size_t backupCount,
                                  const vector<size_t> &keepCounts, std::ostream &out) const
{
    const auto &chunks = activeStorage.chunklist;
    if (chunks.size() != chunklist.size())
    {
        std::cerr << "GC liveness: active storage and online chunk counts differ\n";
        return false;
    }

    enum State : uint8_t { Dead, DependencyOnly, DirectlyLive, Visiting };
    vector<State> states(chunks.size(), Dead);
    vector<uint64_t> path;

    auto addRecipe = [&](const auto &recipes, const string &backupName)
    {
        const auto recipe = recipes.find(backupName);
        if (recipe == recipes.end())
            return true;

        for (uint64_t root : recipe->second)
        {
            uint64_t id = root;
            while (true)
            {
                if (id >= chunks.size() || chunks[id].chunkID != id)
                {
                    std::cerr << "GC liveness: missing chunk " << id << " in " << backupName << '\n';
                    return false;
                }
                if (states[id] == Visiting)
                {
                    std::cerr << "GC liveness: dependency cycle at chunk " << id << '\n';
                    return false;
                }
                if (states[id] != Dead)
                    break;

                states[id] = Visiting;
                path.push_back(id);
                const auto &chunk = chunks[id];
                if (chunk.deltaFlag == NO_DELTA || chunk.deltaFlag == NO_LZ4)
                    break;
                if (chunk.basechunkID < 0)
                {
                    std::cerr << "GC liveness: missing base for delta chunk " << id << '\n';
                    return false;
                }
                id = static_cast<uint64_t>(chunk.basechunkID);
            }

            for (uint64_t visited : path)
                states[visited] = DependencyOnly;
            path.clear();
            states[root] = DirectlyLive;
        }
        return true;
    };

    out << "GC liveness for the final " << (&activeStorage == this ? "online" : "offline")
        << " representation (stored payload bytes)\n"
        << "retained_backups\texpired_backups\tstate\tchunks\tstored_bytes\n";
    size_t retained = 0;
    for (size_t keep : keepCounts)
    {
        while (retained < keep)
        {
            const auto &backup = backupNames[backupCount - ++retained];
            if (!addRecipe(RecipeMap, backup) || !addRecipe(RecipeMap_header, backup))
                return false;
        }

        uint64_t counts[3] = {};
        uint64_t bytes[3] = {};
        for (size_t id = 0; id < chunks.size(); ++id)
        {
            const auto &chunk = chunks[id];
            const auto state = states[id];
            ++counts[state];
            bytes[state] += chunk.deltaFlag == NO_LZ4 ? chunk.chunkSize : chunk.saveSize;
        }

        const char *names[] = {"Dead", "Dependency-Only", "Directly Live"};
        for (State state : {DirectlyLive, DependencyOnly, Dead})
            out << retained << '\t' << (backupCount - retained) << '\t'
                << names[state] << '\t' << counts[state] << '\t' << bytes[state] << '\n';
    }
    return true;
}

bool dataWrite::Recipe_Header_Insert(uint64_t chunkID)
{
    RecipeMap_header[filename].push_back(chunkID);
    return true;
}

void dataWrite::Save_to_File_Chunking(string methodname)
{
    ofstream outfile;
    // uint64_t traceid = 0;
    string filename = "./" + methodname + "_recipe.txt";
    if (!tool::FileExist(filename))
    {
        outfile.open(filename, ios::out);
        outfile << "Traceid,"
                << "ChunkID,"
                << "BasechunkID,"
                << "ChunkSize,"
                << "SaveSize,"
                << "DeltaFlag,"
                //<< "tmpFinesseSize"
                //<< "tmpLocalSize"
                << endl;
    }
    else
    {
        outfile.open(filename, ios::out | ios::binary);
    }

    if (!outfile.is_open())
    {
        cout << "open file failed" << endl;
        return;
    }
    for (int i = 0; i < recipelist.size(); i++)
    {
        uint64_t traceid = i;
        auto tmpChunkrecipe = recipelist[i];
        // Chunk_t tmpChunkrecipe = this->Get_Chunk_Info(chunkID);
        int basechunkID = tmpChunkrecipe.basechunkID;
        uint64_t chunkSize = tmpChunkrecipe.chunkSize;
        uint64_t saveSize = tmpChunkrecipe.saveSize;
        uint64_t chunkID = tmpChunkrecipe.chunkID;

        int DeltaFlag = tmpChunkrecipe.deltaFlag;
        string ChunkFlag;
        // BUG flag

        // cutpoint
        stringstream ss;
        ss << hex << tmpChunkrecipe.chunkSize;
        string cutPoint = ss.str();

        if (DeltaFlag == NO_DELTA)
        {
            ChunkFlag = "Base";
        }
        else if (DeltaFlag == FINESSE_TO_BASE)
        {
            ChunkFlag = "Finesse_To_Base";
        }
        else if (DeltaFlag == FINESSE_DELTA)
        {
            ChunkFlag = "Finesse";
        }
        else if (DeltaFlag == LOCAL_DELTA)
        {
            // cout << "Local" << endl;
            ChunkFlag = "Local";
        }

        outfile << traceid << "," << chunkID << "," << basechunkID << "," << chunkSize << "," << saveSize
                << "," << ChunkFlag << "," << cutPoint << endl;
    }
    outfile.close();
    return;
}
void dataWrite::Save_to_File(string methodname)
{
    ofstream outfile;
    // uint64_t traceid = 0;
    string filename = "./" + methodname + "_recipe.txt";
    if (!tool::FileExist(filename))
    {
        outfile.open(filename, ios::out);
        outfile << "Traceid,"
                << "ChunkID,"
                << "BasechunkID,"
                << "ChunkSize,"
                << "SaveSize,"
                << "DeltaFlag,"
                << "ChunkFlag"
                //<< "tmpFinesseSize"
                //<< "tmpLocalSize"
                << endl;
    }
    else
    {
        outfile.open(filename, ios::out | ios::binary);
    }

    if (!outfile.is_open())
    {
        cout << "open file failed" << endl;
        return;
    }
    for (int i = 0; i < recipelist.size(); i++)
    {
        uint64_t traceid = i;
        auto tmpChunkrecipe = recipelist[i];
        // Chunk_t tmpChunkrecipe = this->Get_Chunk_Info(chunkID);
        int basechunkID = tmpChunkrecipe.basechunkID;
        uint64_t chunkSize = tmpChunkrecipe.chunkSize;
        uint64_t saveSize = tmpChunkrecipe.saveSize;

        uint64_t chunkID = tmpChunkrecipe.chunkID;

        int DeltaFlag = tmpChunkrecipe.deltaFlag;
        string ChunkFlag;
        // BUG flag

        // cutpoint
        stringstream ss;
        ss << hex << tmpChunkrecipe.chunkSize;
        string cutPoint = ss.str();

        if (DeltaFlag == NO_DELTA)
        {
            ChunkFlag = "Base";
        }
        else if (DeltaFlag == FINESSE_TO_BASE)
        {
            ChunkFlag = "Finesse_To_Base";
        }
        else if (DeltaFlag == FINESSE_DELTA)
        {
            ChunkFlag = "Finesse";
        }
        else if (DeltaFlag == LOCAL_DELTA)
        {
            // cout << "Local" << endl;
            ChunkFlag = "Local";
        }

        outfile << traceid << "," << chunkID << "," << basechunkID << "," << chunkSize << "," << saveSize
                << "," << ChunkFlag << endl;
    }
    outfile.close();
    return;
}

void dataWrite::writeContainers()
{
    Container_t tmpContainer;
    bool jobDoneFlag = false;

    while (true)
    {
        if (MQ->done_ && MQ->IsEmpty())
        {
            jobDoneFlag = true;
        }
        // consume a message
        if (MQ->Pop(tmpContainer))
        {
            //  write a container
            // cout << "write a container " << tmpContainer.containerID << endl;
            string fileName = containerName + to_string(tmpContainer.containerID);
            ofstream outfile(fileName);
            if (outfile.is_open())
            {
                // cout << "write id is " << tmpContainer.containerID << " size is " << tmpContainer.size << endl;
                outfile.write(reinterpret_cast<const char *>(&tmpContainer.size), sizeof(tmpContainer.size));

                outfile.write(reinterpret_cast<const char *>(tmpContainer.data), tmpContainer.size);
                // outfile.write(reinterpret_cast<const char *>(&tmpContainer.size), sizeof(tmpContainer.size));
                // outfile << tmpContainer.data;
                outfile.close();
                // cout << "write done" << endl;
            }
            else
            {
                cout << "open file failed" << endl;
            }
        }

        if (jobDoneFlag)
        {
            break;
        }
    }
    // cout << "write done" << endl;

    return;
}

void dataWrite::ProcessLastContainer()
{
    // if (curContainer.size != 0)
    // {
    //     MQ->Push(curContainer);
    // }
    // MQ->done_ = true;
    if (curContainer.size != 0)
    {
        string fileName = containerName + to_string(curContainer.containerID);
        ofstream outfile(fileName);
        if (outfile.is_open())
        {
            outfile.write(reinterpret_cast<const char *>(&curContainer.size), sizeof(curContainer.size));
            outfile.write(reinterpret_cast<const char *>(curContainer.data), curContainer.size);

            outfile.close();
        }
        else
        {
            cout << "open file failed" << endl;
        }
    }

    return;
}

bool dataWrite::isLz4(int id)
{
    if (chunklist[id].deltaFlag == NO_DELTA)
    {
        return true;
    }
    else
    {
        return false;
    }
}

Chunk_t dataWrite::Get_Chunk_MetaInfo(int id)
{
    // std::lock_guard<std::mutex> lock(mtx);
    if (chunklist.size() < id)
    {
        cout << "errorrrr!" << endl;
        cout << "size is " << chunklist.size() << " id is " << id << endl;
    }
    auto ret = chunklist[id];
    return ret;
}

void dataWrite::PrintMetrics()
{
    cout << "load container times: " << loadContainerTimes << endl;
    cout << "cache hit times: " << cacheHitTimes << endl;

    //计算cache命中率
    uint64_t totalAccess = loadContainerTimes + cacheHitTimes;
    double hitRate = 0.0;
    if (totalAccess > 0)
    {
        hitRate = static_cast<double>(cacheHitTimes) / totalAccess * 100.0;
    }
    cout << "Cache hit rate: " << hitRate << "%" << endl;

    auto readIOTimeMin = std::chrono::duration_cast<std::chrono::seconds>(readIOTime);
    cout << "Read IO time: " << readIOTimeMin.count() << " seconds" << endl;
    auto writeIOTimeMin = std::chrono::duration_cast<std::chrono::seconds>(writeIOTime);
    cout << "Write IO time: " << writeIOTimeMin.count() << " seconds" << endl;
    auto UpdateCacheTimeMin = std::chrono::duration_cast<std::chrono::seconds>(UpdateCacheTime);
    cout << "Update Cache time: " << UpdateCacheTimeMin.count() << "seconds" << endl;
    auto readCacheTimeMin = std::chrono::duration_cast<std::chrono::seconds>(readCacheTime);
    cout << "Read Cache time: " << readCacheTimeMin.count() << "seconds" << endl;
    return;
}

// bool dataWrite::isDuplicate(int id)
// {
//     // cout << 777 <<endl;
//     if (chunklist[id].dedupChunks.size() != 0)
//     {
//         // cout << "is duplicate" << endl;
//         return true;
//     }
//     else
//     {
//         // cout << "not duplicate" << endl;
//         return false;
//     }
// }
uint8_t *dataWrite::xd3_decode(const uint8_t *in, size_t in_size, const uint8_t *ref, size_t ref_size, size_t *res_size) // 更改函数
{
    const auto max_buffer_size = CONTAINER_MAX_SIZE * 2;
    uint8_t *buffer;
    buffer = (uint8_t *)malloc(max_buffer_size);
    size_t sz;
    // cout << sz << endl;
    // cout << "max_buffer_size:" << max_buffer_size << endl;
    // auto ret = xd3_decode_memory(in, in_size, ref, ref_size, buffer, &sz, max_buffer_size, 0);
    auto ret = xd3_decode_memory(in, in_size, ref, ref_size, buffer, &sz, max_buffer_size, 0);
    if (ret != 0)
    {
        cout << "decode error" << endl;
        cout << "ret code is " << ret << endl;
        const char *errMsg = xd3_strerror(ret);
        if (errMsg != nullptr)
        {
            printf("%s\n", errMsg);
        }
        else
        {
            printf("Unknown error\n");
        }
    }
    uint8_t *res;
    res = (uint8_t *)malloc(sz);
    *res_size = sz;

    // printf("xdxd3的mem前\n");

    // cout << sz << endl;

    memcpy(res, buffer, sz);
    // printf("xdxd3的mem后\n");
    free(buffer);
    // printf("buffer后\n");
    return res;
}
uint32_t dataWrite::CutPointTarFast(const uint8_t *src, const uint32_t len)
{
    switch (Next_Chunk_Type)
    {
    case FILE_HEADER:
    {
        uint8_t data[12];
        std::memcpy(data, src + 124, 12);

        Next_Chunk_Size = 0;
        for (int i = 0; i < 11; i++)
        {
            Next_Chunk_Size = Next_Chunk_Size * 8 + data[i] - 48;
        }
        if (*(src + 156) == REGTYPE)
        {
            if (Next_Chunk_Size <= CONTAINER_MAX_SIZE)
                Next_Chunk_Type = FILE_CHUNK;
            else
            {
                Next_Chunk_Type = BIG_CHUNK;
                Big_Chunk_Size = (Next_Chunk_Size + 511) / 512 * 512;
                Big_Chunk_Offset = 0;
                // Big_Chunk_Allowance = Next_Chunk_Size / CONTAINER_MAX_SIZE;
                // Big_Chunk_Last_Size = Next_Chunk_Size % CONTAINER_MAX_SIZE;
                // if (Big_Chunk_Last_Size == 0)
                // {
                //     Big_Chunk_Allowance--;
                //     Big_Chunk_Last_Size = CONTAINER_MAX_SIZE;
                // }
            }
        }
        if (*(src + 156) == AREGTYPE)
        {
            Next_Chunk_Size = 0;
            for (int i = 0; i < 11; i++)
            {
                Next_Chunk_Size = Next_Chunk_Size * 8 + data[i];
            }
            if (Next_Chunk_Size <= CONTAINER_MAX_SIZE)
                Next_Chunk_Type = FILE_CHUNK;
            else
            {
                Next_Chunk_Type = BIG_CHUNK;
                Big_Chunk_Size = (Next_Chunk_Size + 511) / 512 * 512;
                Big_Chunk_Offset = 0;
                // Big_Chunk_Allowance = Next_Chunk_Size / CONTAINER_MAX_SIZE;
                // Big_Chunk_Last_Size = Next_Chunk_Size % CONTAINER_MAX_SIZE;
                // if (Big_Chunk_Last_Size == 0)
                // {
                //     Big_Chunk_Allowance--;
                //     Big_Chunk_Last_Size = CONTAINER_MAX_SIZE;
                // }
            }
        }
        if (*(src + 156) == 'x' || *(src + 156) == GNUTYPE_LONGNAME)
            Next_Chunk_Type = FILE_CHUNK;
        /*use to debug*/
        // cout<<"Next_Chunk_Flag: " <<int(*(src + 156));
        // cout<<"Next_Chunk_Type: " <<Next_Chunk_Type;
        // cout<<"Next_Chunk_Size: "<<Next_Chunk_Size<<endl;
        // if(int(*(src + 156)) == 32||int(*(src + 156)) == 0){
        //     for(int i=0;i<512;i++)
        //     cout<<src[i]<<" ";
        //     cout<<endl;
        // }

        if (len >= 512)
            return 512;
        else
        {
            // printf("emmmm");
            return len;
        }
        break;
    }
    case FILE_CHUNK:
    {
        uint32_t roundedUp = (Next_Chunk_Size + 511) / 512 * 512;
        Next_Chunk_Type = FILE_HEADER;
        Next_Chunk_Size = 512;
        if (roundedUp < len)
            return roundedUp;
        else
            return len;
        break;
    }
    case BIG_CHUNK:
    {
        if (Big_Chunk_Size - Big_Chunk_Offset > maxChunkSize)
        {
            // Big_Chunk_Allowance--;
            // cout << " BigChunkSize is " << Big_Chunk_Size << " BigChunkOffset is" << Big_Chunk_Offset << endl;
            uint32_t cp = CutPointFastCDC(src,
                                          Big_Chunk_Size - Big_Chunk_Offset);
            Big_Chunk_Offset += cp;
            // cout << "offset is " << Big_Chunk_Offset << " cp is " << cp << endl;
            return cp;
            // return CONTAINER_MAX_SIZE;
        }
        else
        {
            Next_Chunk_Type = FILE_HEADER;
            return Big_Chunk_Size - Big_Chunk_Offset;
        }
        break;
    }
    }
}

uint32_t dataWrite::CutPointFastCDC(const uint8_t *src, const uint32_t len)
{
    uint32_t n;
    uint32_t fp = 0;
    uint32_t i;
    i = min(len, static_cast<uint32_t>(minChunkSize));
    n = min(normalSize, len);
    for (; i < n; i++)
    {
        fp = (fp >> 1) + GEAR[src[i]];
        if (!(fp & maskS))
        {
            return (i + 1);
        }
    }

    n = min(static_cast<uint32_t>(maxChunkSize), len);
    for (; i < n; i++)
    {
        fp = (fp >> 1) + GEAR[src[i]];
        if (!(fp & maskL))
        {
            return (i + 1);
        }
    }
    return i;
};
uint32_t dataWrite::CalNormalSize(const uint32_t min, const uint32_t av, const uint32_t max)
{
    uint32_t off = min + DivCeil(min, 2);
    if (off > av)
    {
        off = av;
    }
    uint32_t diff = av - off;
    if (diff > max)
    {
        return max;
    }
    return diff;
}
inline uint32_t dataWrite::DivCeil(uint32_t a, uint32_t b)
{
    uint32_t tmp = a / b;
    if (a % b == 0)
    {
        return tmp;
    }
    else
    {
        return (tmp + 1);
    }
}
uint32_t dataWrite::GenerateFastCDCMask(uint32_t bits)
{
    uint32_t tmp;
    tmp = (1 << CompareLimit(bits, 1, 31)) - 1;
    return tmp;
}
inline uint32_t dataWrite::CompareLimit(uint32_t input, uint32_t lower, uint32_t upper)
{
    if (input <= lower)
    {
        return lower;
    }
    else if (input >= upper)
    {
        return upper;
    }
    else
    {
        return input;
    }
}

void dataWrite::SetFilename(string name)
{
    filename.assign(name);
    return;
}
void dataWrite::chunkprint(const Chunk_t chunk)
{
    cout << " chunkID: " << chunk.chunkID << endl;
    cout << " chunkSize: " << chunk.chunkSize << endl;
    cout << " saveSize: " << chunk.saveSize << endl;
    cout << " deltaFlag: " << chunk.deltaFlag << endl;
    // cout << " chunkPtr: " << chunk.chunkPtr << endl;
    cout << " loadFromDisk: " << chunk.loadFromDisk << endl;
    cout << " Offset: " << chunk.offset << endl;
    cout << " containerID: " << chunk.containerID << endl;
    cout << endl;
}

void dataWrite::Save_to_File_unique(string methodname)
{
    ofstream outfile;
    // uint64_t traceid = 0;
    string filename = "./" + methodname + "_chunkIndex.txt";
    if (!tool::FileExist(filename))
    {
        outfile.open(filename, ios::out);
        outfile << "ChunkID,"
                << "BasechunkID,"
                << "ChunkSize,"
                << "SaveSize,"
                << "DeltaFlag,"
                << "loadFromDisk, "
                << "HeaderFlag, "
                << "offset, "
                << "containerID, "
                << endl;
    }
    else
    {
        outfile.open(filename, ios::out | ios::binary);
    }

    if (!outfile.is_open())
    {
        cout << "open file failed" << endl;
        return;
    }
    for (int i = 0; i < chunklist.size(); i++)
    {
        Chunk_t tmpChunk = this->Get_Chunk_MetaInfo(i);
        outfile << tmpChunk.chunkID << "," << tmpChunk.basechunkID << "," << tmpChunk.chunkSize << "," << tmpChunk.saveSize
                << "," << (uint64_t)tmpChunk.deltaFlag << "," << tmpChunk.loadFromDisk << "," << tmpChunk.HeaderFlag << ","
                << tmpChunk.offset << "," << tmpChunk.containerID << endl;
    }
    outfile.close();
    return;
}

Chunk_t dataWrite::xd3_recursive_restore_offline_time(uint64_t BasechunkId)
{
    // SetTime(startMiDelta);
    std::vector<Chunk_t> chunkChain;
    Chunk_t basechunk;
    size_t basechunk_size = 0;
    chunkChain.push_back(Get_Chunk_MetaInfo(BasechunkId));
    // if only one layer
    if (chunkChain.back().basechunkID < 0)
    {
        chunkChain.back() = Get_Chunk_Info(chunkChain.back().chunkID);
        cout << "?????" << std::endl;

        return chunkChain.back();
    }

    // collect all delta chain blocks
    while (chunkChain.back().basechunkID >= 0)
        chunkChain.push_back(Get_Chunk_MetaInfo(chunkChain.back().basechunkID));

    // Count base dependencies for the requested delta chunk only. The chain
    // contains the requested chunk followed by each ancestor, ending at a
    // lossless root, so each ancestor contributes one dependency.
    if (trackRestoreDependencyDepth)
    {
        const uint64_t baseDependencyCount = chunkChain.size() - 1;
        ++restoreDependencyBaseCountHistogram[baseDependencyCount];
        ++restoreDeltaChunkCount;
    }

    // push the last chunk
    auto startIO = std::chrono::high_resolution_clock::now();
    chunkChain.back() = Get_Chunk_Info(chunkChain.back().chunkID);
    auto endIO = std::chrono::high_resolution_clock::now();
    restoreIOTime += (endIO - startIO);

    if (chunkChain.back().containerID != prevContainerID)
        multi++;
    prevContainerID = chunkChain.back().containerID;

    memcpy(CombinedBuffer, chunkChain.back().chunkPtr, chunkChain.back().chunkSize);
    basechunk.loadFromDisk = false;
    basechunk.chunkSize = chunkChain.back().chunkSize;
    basechunk.chunkPtr = CombinedBuffer;
    basechunk.chunkID = chunkChain.back().chunkID;
    if (chunkChain.back().loadFromDisk)
        free(chunkChain.back().chunkPtr); // free base chunk memory

    for (int i = chunkChain.size() - 2; i >= 0; i--)
    {
        auto startIO = std::chrono::high_resolution_clock::now();
        chunkChain[i] = Get_Chunk_Info(chunkChain[i].chunkID);
        auto endIO = std::chrono::high_resolution_clock::now();
        restoreIOTime += (endIO - startIO);

        if (i == 0)
        {
            if (chunkChain[i].containerID != prevContainerID)
                single++;
            prevContainerID = chunkChain[i].containerID;
        }
        else
        {
            if (chunkChain[i].containerID != prevContainerID)
                multi++;
            prevContainerID = chunkChain[i].containerID;
        }

        auto decodeStart = std::chrono::high_resolution_clock::now();
        uint8_t *basechunk_ptr = xd3_decode(chunkChain[i].chunkPtr, chunkChain[i].saveSize,
                                            basechunk.chunkPtr, basechunk.chunkSize, &basechunk_size);
        auto decodeEnd = std::chrono::high_resolution_clock::now();
        restoreDecodeTime += (decodeEnd - decodeStart);
        restoreDecodeCount++;

        if (chunkChain[i].chunkSize != basechunk_size)
        {
            cout << "xd3 recursive restore error, chunk size mismatch" << endl;
            cout << "id " << chunkChain[i].chunkID << " chunkChain[i].chunkSize : " << chunkChain[i].chunkSize << "chunkChain[i].saveSize: " << chunkChain[i].saveSize
                 << " basechunksize " << basechunk.chunkSize << " restore basechunk_size : " << basechunk_size << endl;
            basechunk.chunkSize = 0;
            return basechunk;
        }
        if (chunkChain[i].loadFromDisk)
            free(chunkChain[i].chunkPtr);
        memcpy(CombinedBuffer, basechunk_ptr, basechunk_size);
        basechunk.chunkSize = chunkChain[i].chunkSize; // update size
        basechunk.FirstChildID = chunkChain[i].FirstChildID;
        basechunk.chunkID = chunkChain[i].chunkID;
        free(basechunk_ptr);

        basechunk_size = 0;
    }

    return basechunk;
}

void dataWrite::ClearContainerCache()
{
    if (containerCache)
        containerCache->ClearCache();
}
