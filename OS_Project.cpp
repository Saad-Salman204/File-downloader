#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <curl/curl.h>
#include <string.h>
#include <semaphore.h>

#define CHUNK_SIZE 1024 * 1024 // 1MB chunks
#define BUFFER_SIZE 10 // Buffer size for producer-consumer

// Struct to store thread data
typedef struct {
    int thread_id;
    long start;
    long end;
    char data[CHUNK_SIZE];
    size_t data_size;
} Chunk;

// Shared buffer and synchronization primitives
Chunk buffer[BUFFER_SIZE];
int in = 0, out = 0;
sem_t empty, full;
pthread_mutex_t mutex;

char url[2048];
char output_filename[256];
int num_threads;
double file_size;

size_t write_callback(void *ptr, size_t size, size_t nmemb, void *stream) {
    memcpy(((Chunk *)stream)->data, ptr, size * nmemb);
    return size * nmemb;
}

void *download_chunk(void *arg) {
    int thread_id = *(int *)arg;
    long start = thread_id * (file_size / num_threads);
    long end = (thread_id == num_threads - 1) ? file_size - 1 : (start + (file_size / num_threads) - 1);

    CURL *curl = curl_easy_init();
    if (!curl) return NULL;

    char range_header[128];
    snprintf(range_header, sizeof(range_header), "%ld-%ld", start, end);
    
    Chunk chunk;
    chunk.thread_id = thread_id;
    chunk.start = start;
    chunk.end = end;

    curl_easy_setopt(curl, CURLOPT_URL, url);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_callback);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &chunk);
    curl_easy_setopt(curl, CURLOPT_RANGE, range_header);
    curl_easy_perform(curl);
    curl_easy_cleanup(curl);

    chunk.data_size = end - start + 1;

    // Producer: Add chunk to buffer
    sem_wait(&empty);
    pthread_mutex_lock(&mutex);
    buffer[in] = chunk;
    in = (in + 1) % BUFFER_SIZE;
    pthread_mutex_unlock(&mutex);
    sem_post(&full);
    return NULL;
}

double get_file_size() {
    CURL *curl = curl_easy_init();
    if (!curl) return -1;
    curl_easy_setopt(curl, CURLOPT_URL, url);
    curl_easy_setopt(curl, CURLOPT_NOBODY, 1L);
    if (curl_easy_perform(curl) != CURLE_OK) {
        curl_easy_cleanup(curl);
        return -1;
    }
    double content_length = 0;
    curl_easy_getinfo(curl, CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &content_length);
    curl_easy_cleanup(curl);
    return content_length;
}

void *write_to_file(void *arg) {
    FILE *output_file = fopen(output_filename, "wb");
    if (!output_file) return NULL;

    for (int i = 0; i < num_threads; i++) {
        sem_wait(&full);
        pthread_mutex_lock(&mutex);
        fwrite(buffer[out].data, 1, buffer[out].data_size, output_file);
        out = (out + 1) % BUFFER_SIZE;
        pthread_mutex_unlock(&mutex);
        sem_post(&empty);
    }

    fclose(output_file);
    printf("Download completed successfully.\n");
    return NULL;
}

int main(int argc, char *argv[]) {
    if (argc != 4) {
        fprintf(stderr, "Usage: %s <URL> <number_of_threads> <output_filename>\n", argv[0]);
        return 1;
    }

    strcpy(url, argv[1]);
    num_threads = atoi(argv[2]);
    strcpy(output_filename, argv[3]);

    file_size = get_file_size();
    if (file_size <= 0) {
        fprintf(stderr, "Failed to retrieve file size.\n");
        return 1;
    }

    pthread_t threads[num_threads], writer_thread;
    int thread_ids[num_threads];

    // Initialize semaphores and mutex
    sem_init(&empty, 0, BUFFER_SIZE);
    sem_init(&full, 0, 0);
    pthread_mutex_init(&mutex, NULL);

    // Create writer (consumer) thread
    pthread_create(&writer_thread, NULL, write_to_file, NULL);

    // Create downloader (producer) threads
    for (int i = 0; i < num_threads; i++) {
        thread_ids[i] = i;
        pthread_create(&threads[i], NULL, download_chunk, &thread_ids[i]);
    }

    // Join all threads
    for (int i = 0; i < num_threads; i++) {
        pthread_join(threads[i], NULL);
    }
    pthread_join(writer_thread, NULL);

    // Cleanup
    sem_destroy(&empty);
    sem_destroy(&full);
    pthread_mutex_destroy(&mutex);

    return 0;
}
