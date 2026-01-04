// Collaborative Text Editor - Header Includes
// System headers for shared memory, message queues, file operations, and threading

// Standard C++ libraries
#include <bits/stdc++.h>  // Includes most standard C++ headers

// System call headers for inter-process communication
#include <sys/ipc.h>     // Inter-process communication key management
#include <sys/shm.h>     // Shared memory operations
#include <sys/stat.h>    // File status information
#include <sys/types.h>   // System data types
#include <sys/msg.h>     // Message queue operations

// POSIX operating system API
#include <unistd.h>      // Standard symbolic constants and types
#include <fcntl.h>       // File control options

// Time and formatting utilities
#include <ctime>         // C time handling functions
#include <iomanip>       // Input/output manipulators

// Signal handling and concurrency
#include <signal.h>      // Signal handling functions
#include <thread>        // C++ thread support
#include <atomic>        // Atomic operations for thread safety
#include <chrono>        // Time utilities for precise timing
#include <algorithm>     // Algorithms like sort, min, max

// Use standard namespace for cleaner code
using namespace std;

// ============================================================================
// APPLICATION CONSTANTS AND CONFIGURATION
// ============================================================================

// User management constants
const int MAX_USERS = 5;                    // Maximum number of concurrent users supported

// Shared memory configuration
const int SHM_KEY = 12345;                  // Key for shared memory segment

// Timing and polling configuration  
const int POLL_INTERVAL = 2;                // Seconds between file change checks

// Message queue configuration
const int MSG_KEY_BASE = 7000;              // Base key for generating message queue keys
const int MAX_MSG_SIZE = 1024;              // Maximum size of a single message

// Operational thresholds
const int OPS_BEFORE_MERGE = 5;             // Number of operations to accumulate before merging

// Default document content
const string INITIAL_CONTENT = 
    "Line 0: Hello World\n"
    "Line 1: This is a collaborative editor\n"
    "Line 2: Welcome to SyncText\n"
    "Line 3: Edit this document and see real-time updates\n";

// ============================================================================
// DOCUMENT OPERATION TYPES
// ============================================================================

// Defines the types of editing operations users can perform
enum OperationType { 
    INSERT,    // Add new text at a specific position
    DELETE,    // Remove text from a specific range  
    REPLACE    // Replace text in a specific range with new text
};

// ============================================================================
// MESSAGE QUEUE DATA STRUCTURES
// ============================================================================

// Structure for sending editing operations between users via message queues
struct Message {
    long message_type;                    // Message queue type identifier
    OperationType operation_type;         // Type of edit operation (INSERT/DELETE/REPLACE)
    int line_number;                      // Document line number being modified
    int start_column;                     // Starting column position of the change
    int end_column;                       // Ending column position of the change
    char old_content[256];                // Text being removed or replaced
    char new_content[256];                // Text being inserted or replacement text
    long long timestamp;                  // When the change was made (milliseconds since epoch)
    char user_id[20];                     // ID of user who made the change
    char sender_id[20];                   // ID of user sending this message
};

// ============================================================================
// DOCUMENT UPDATE DATA STRUCTURES
// ============================================================================

// Represents a single document editing operation with conversion methods
struct Update {
    OperationType operation_type;         // Type of edit operation
    int line_number;                      // Document line number being modified
    int start_column;                     // Starting column of the change
    int end_column;                       // Ending column of the change
    string old_content;                   // Content being removed (as string)
    string new_content;                   // Content being added (as string)
    long long timestamp;                  // When change occurred
    string user_id;                       // ID of user who made this change
    
    // Constructor to initialize all update fields
    Update(OperationType operation, int line, int start_col, int end_col, 
           const string& old_text, const string& new_text, 
           long long change_timestamp, const string& user_identifier) 
        : operation_type(operation), line_number(line), start_column(start_col), end_column(end_col),
          old_content(old_text), new_content(new_text), timestamp(change_timestamp), user_id(user_identifier) {}
    
    // Convert this Update to a Message for sending via message queue
    Message toMessage(const string& sender_identifier) const {
        Message message;
        message.message_type = 1;  // Fixed message type for all edit operations
        message.operation_type = operation_type;
        message.line_number = line_number;
        message.start_column = start_column;
        message.end_column = end_column;
        
        // Safely copy string content to character arrays with null termination
        strncpy(message.old_content, old_content.c_str(), sizeof(message.old_content) - 1);
        strncpy(message.new_content, new_content.c_str(), sizeof(message.new_content) - 1);
        
        message.timestamp = timestamp;
        strncpy(message.user_id, user_id.c_str(), sizeof(message.user_id) - 1);
        strncpy(message.sender_id, sender_identifier.c_str(), sizeof(message.sender_id) - 1);
        
        // Ensure null termination for all string fields
        message.old_content[sizeof(message.old_content) - 1] = '\0';
        message.new_content[sizeof(message.new_content) - 1] = '\0';
        message.user_id[sizeof(message.user_id) - 1] = '\0';
        message.sender_id[sizeof(message.sender_id) - 1] = '\0';
        
        return message;
    }
    
    // Create an Update object from a received Message
    static Update fromMessage(const Message& received_message) {
        return Update(
            received_message.operation_type,
            received_message.line_number,
            received_message.start_column,
            received_message.end_column,
            string(received_message.old_content),
            string(received_message.new_content),
            received_message.timestamp,
            string(received_message.user_id)
        );
    }
    
    // Get current time as timestamp for conflict resolution
    static long long getCurrentTimestamp() {
        auto current_time = chrono::system_clock::now();
        return chrono::duration_cast<chrono::milliseconds>(
            current_time.time_since_epoch()).count();
    }
    
    // Check if this update conflicts with another update (overlapping edits)
    bool conflictsWith(const Update& other_update) const {
        // Only check conflicts on the same line
        if (line_number != other_update.line_number) return false;
        
        // Check if the column ranges overlap
        bool has_overlap = (start_column < other_update.end_column) && (end_column > other_update.start_column);
        return has_overlap;
    }
};

// ============================================================================
// USER MANAGEMENT DATA STRUCTURES
// ============================================================================

// Information about a single user in the collaborative session
struct UserInfo {
    char user_id[20];                     // Unique identifier for the user
    char queue_name[50];                  // Name of user's message queue
    bool is_active;                       // Whether user is currently active
    time_t last_seen_time;                // When user was last active
    int message_queue_id;                 // System ID of user's message queue
};

// Global registry of all users in shared memory
struct SharedRegistry {
    UserInfo users[MAX_USERS];            // Array of all registered users
    int active_user_count;                // Number of currently active users
};

// ============================================================================
// DOCUMENT MANAGEMENT CLASS
// ============================================================================

// Handles file operations, change detection, and document content management
class Document {
private:
    string document_filename;              // Name of the document file for this user
    vector<string> document_content;       // Current content loaded in memory
    time_t last_modified_time;             // Last known modification time of file
    string user_identifier;                // ID of the user owning this document
    vector<Update> applied_operations_history; // History of all applied edit operations
    
public:
    // Constructor: Sets up document file for a specific user
    Document(const string& user_id) : user_identifier(user_id) {
        document_filename = user_id + "_doc.txt";
        initializeDocumentFile();
        loadDocumentContent();
        updateLastModifiedTime();
    }
    
    // Create or reset the document file with initial content
    void initializeDocumentFile() {
        ofstream output_file(document_filename);
        output_file << INITIAL_CONTENT;
        output_file.close();
        cout << "Created/Reset document: " << document_filename << endl;
    }
    
    // Load current content from file into memory
    void loadDocumentContent() {
        document_content.clear();
        ifstream input_file(document_filename);
        string current_line;
        while (getline(input_file, current_line)) {
            document_content.push_back(current_line);
        }
        input_file.close();
    }
    
    // Save new content to file and update in-memory copy
    void saveContent(const vector<string>& updated_content) {
        ofstream output_file(document_filename);
        for (const auto& line : updated_content) {
            output_file << line << "\n";
        }
        output_file.close();
        document_content = updated_content;
        updateLastModifiedTime();
    }
    
    // Update the stored modification time from file system
    void updateLastModifiedTime() {
        struct stat file_status;
        if (stat(document_filename.c_str(), &file_status) == 0) {
            last_modified_time = file_status.st_mtime;
        }
    }
    
    // Check if the document file has been modified since last load
    bool hasChanged() {
        struct stat file_status;
        if (stat(document_filename.c_str(), &file_status) == 0) {
            return file_status.st_mtime != last_modified_time;
        }
        return false;
    }
    
    // Detect and return all changes made to the document since last check
    vector<Update> detectChanges() {
        vector<Update> detected_changes;
        vector<string> previous_content = document_content;  // Save old content for comparison
        loadDocumentContent();  // Reload current content from file
        updateLastModifiedTime();
        
        // Compare each line between old and new content
        int total_lines = max(previous_content.size(), document_content.size());
        for (int line_index = 0; line_index < total_lines; line_index++) {
            string old_line = (line_index < previous_content.size()) ? previous_content[line_index] : "";
            string new_line = (line_index < document_content.size()) ? document_content[line_index] : "";
            
            if (old_line != new_line) {
                // Find precise changes within this line
                vector<Update> line_specific_changes = detectPreciseLineChanges(line_index, old_line, new_line);
                detected_changes.insert(detected_changes.end(), line_specific_changes.begin(), line_specific_changes.end());
            }
        }
        
        return detected_changes;
    }
    
    // Analyze changes between two versions of a single line
    vector<Update> detectPreciseLineChanges(int line_number, const string& old_line_content, const string& new_line_content) {
        vector<Update> line_changes;
        
        int old_line_length = old_line_content.length();
        int new_line_length = new_line_content.length();
        int minimum_length = min(old_line_length, new_line_length);
        
        // Find starting position where lines differ
        int change_start_column = 0;
        while (change_start_column < minimum_length && old_line_content[change_start_column] == new_line_content[change_start_column]) {
            change_start_column++;
        }
        
        // Find ending position where lines differ (from the end)
        int old_line_end = old_line_length - 1;
        int new_line_end = new_line_length - 1;
        while (old_line_end >= change_start_column && new_line_end >= change_start_column && 
               old_line_content[old_line_end] == new_line_content[new_line_end]) {
            old_line_end--;
            new_line_end--;
        }
        
        int change_end_column = max(old_line_end, new_line_end) + 1;
        
        // Extract the changed portions
        string removed_content = (change_start_column <= old_line_end) ? 
            old_line_content.substr(change_start_column, old_line_end - change_start_column + 1) : "";
        string added_content = (change_start_column <= new_line_end) ? 
            new_line_content.substr(change_start_column, new_line_end - change_start_column + 1) : "";
        
        // Determine operation type based on change pattern
        OperationType change_type;
        if (removed_content.empty() && !added_content.empty()) {
            change_type = INSERT;
        } else if (!removed_content.empty() && added_content.empty()) {
            change_type = DELETE;
        } else {
            change_type = REPLACE;
        }
        
        // Create update object for this change
        line_changes.push_back(Update(change_type, line_number, change_start_column, change_end_column, 
                                    removed_content, added_content, Update::getCurrentTimestamp(), user_identifier));
        
        return line_changes;
    }
    
    // Generate new document content by applying all operations to initial content
    vector<string> generateDocument(const vector<Update>& new_operations) {
        // Add new operations to history
        applied_operations_history.insert(applied_operations_history.end(), new_operations.begin(), new_operations.end());
        
        // Start with initial document content
        vector<string> generated_content;
        stringstream content_stream(INITIAL_CONTENT);
        string current_line;
        while (getline(content_stream, current_line)) {
            generated_content.push_back(current_line);
        }
        
        // Apply each operation in sequence
        for (const auto& operation : applied_operations_history) {
            // Ensure the line exists in the document
            while (generated_content.size() <= operation.line_number) {
                generated_content.push_back("");
            }
            
            string& target_line = generated_content[operation.line_number];
            
            // Apply operation based on type
            switch (operation.operation_type) {
                case INSERT:
                    if (operation.start_column <= target_line.length()) {
                        target_line.insert(operation.start_column, operation.new_content);
                    } else {
                        // Pad with spaces if insertion point is beyond current line length
                        target_line.resize(operation.start_column, ' ');
                        target_line += operation.new_content;
                    }
                    break;
                    
                case DELETE:
                    if (operation.start_column < target_line.length()) {
                        int characters_to_delete = min(operation.end_column - operation.start_column, 
                                                     (int)target_line.length() - operation.start_column);
                        target_line.erase(operation.start_column, characters_to_delete);
                    }
                    break;
                    
                case REPLACE:
                    // First delete the old content
                    if (operation.start_column < target_line.length()) {
                        int replacement_length = min(operation.end_column - operation.start_column, 
                                                   (int)target_line.length() - operation.start_column);
                        target_line.erase(operation.start_column, replacement_length);
                    }
                    // Then insert the new content
                    if (operation.start_column <= target_line.length()) {
                        target_line.insert(operation.start_column, operation.new_content);
                    } else {
                        // Pad with spaces if replacement point is beyond current line length
                        target_line.resize(operation.start_column, ' ');
                        target_line += operation.new_content;
                    }
                    break;
            }
        }
        
        return generated_content;
    }
    
    // Display current document content with formatting
    void display() {
        cout << "\n=== UPDATED DOCUMENT ===" << endl;
        cout << "Document: " << document_filename << endl;
        cout << "Last updated: " << getCurrentTime() << endl;
        cout << "----------------------------------------" << endl;
        
        for (size_t line_index = 0; line_index < document_content.size(); line_index++) {
            cout << "Line " << line_index << ": " << document_content[line_index] << endl;
        }
        
        cout << "----------------------------------------" << endl;
    }
    
    // Get current time as formatted string for display
    string getCurrentTime() {
        time_t current_time = time(nullptr);
        tm* time_structure = localtime(&current_time);
        char time_buffer[80];
        strftime(time_buffer, sizeof(time_buffer), "%H:%M:%S", time_structure);
        return string(time_buffer);
    }
};

// ============================================================================
// FORWARD DECLARATIONS AND GLOBAL REFERENCES
// ============================================================================

// Forward declaration to allow reference before full class definition
class CollaborativeEditor;

// Global pointer for handling clean application exit
CollaborativeEditor* global_editor = nullptr;

// ============================================================================
// USER REGISTRY MANAGEMENT CLASS
// ============================================================================

// Manages user registration, shared memory, and message queue coordination
class UserRegistry {
private:
    int shared_memory_id;                  // ID of the shared memory segment
    SharedRegistry* shared_registry;       // Pointer to shared memory structure
    string current_user_id;                // ID of the current user
    bool is_first_user_in_session;         // Whether this user created the registry
    int user_message_queue_id;             // Message queue ID for this user
    
public:
    // Constructor: Sets up shared memory and registers the user
    UserRegistry(const string& user_identifier) : current_user_id(user_identifier), is_first_user_in_session(false) {
        // Create or access shared memory segment
        shared_memory_id = shmget(SHM_KEY, sizeof(SharedRegistry), IPC_CREAT | 0666);
        
        if (shared_memory_id == -1) {
            perror("Shared memory creation failed");
            exit(1);
        }
        
        // Attach to the shared memory segment
        shared_registry = (SharedRegistry*)shmat(shared_memory_id, NULL, 0);
        if (shared_registry == (void*)-1) {
            perror("Shared memory attachment failed");
            exit(1);
        }
        
        // Check if shared memory needs initialization (first user scenario)
        bool requires_initialization = true;
        for (int user_index = 0; user_index < shared_registry->active_user_count; user_index++) {
            if (shared_registry->users[user_index].is_active) {
                requires_initialization = false;
                break;
            }
        }
        
        // Initialize shared memory if this is the first active user
        if (requires_initialization || shared_registry->active_user_count == 0) {
            shared_registry->active_user_count = 0;
            cout << "Initialized new shared memory registry" << endl;
        }
        
        createUserMessageQueue();
        registerCurrentUser();
    }
    
    // Destructor: Clean up shared memory and message queue resources
    ~UserRegistry() {
        unregisterCurrentUser();
        shmdt(shared_registry);
        msgctl(user_message_queue_id, IPC_RMID, NULL);
    }
    
    // Create a unique message queue for this user
    void createUserMessageQueue() {
        int queue_key = MSG_KEY_BASE + computeUserIDHash(current_user_id);
        user_message_queue_id = msgget(queue_key, IPC_CREAT | 0666);
        if (user_message_queue_id == -1) {
            perror("Message queue creation failed");
            exit(1);
        }
        cout << "Created message queue for user: " << current_user_id << " (ID: " << user_message_queue_id << ")" << endl;
    }
    
    // Generate a hash value from user ID for message queue key generation
    int computeUserIDHash(const string& user_identifier) {
        int hash_value = 0;
        for (char character : user_identifier) {
            hash_value = hash_value * 31 + character;
        }
        return abs(hash_value) % 1000;
    }
    
    // Register current user in the shared memory registry
    void registerCurrentUser() {
        // Check if user already exists for reconnection
        for (int user_index = 0; user_index < shared_registry->active_user_count; user_index++) {
            if (strcmp(shared_registry->users[user_index].user_id, current_user_id.c_str()) == 0) {
                shared_registry->users[user_index].is_active = true;
                shared_registry->users[user_index].last_seen_time = time(nullptr);
                shared_registry->users[user_index].message_queue_id = user_message_queue_id;
                cout << "Reconnected existing user: " << current_user_id << endl;
                return;
            }
        }
        
        // Register new user if space is available
        if (shared_registry->active_user_count < MAX_USERS) {
            strcpy(shared_registry->users[shared_registry->active_user_count].user_id, current_user_id.c_str());
            string queue_identifier = "/editor_" + current_user_id;
            strcpy(shared_registry->users[shared_registry->active_user_count].queue_name, queue_identifier.c_str());
            shared_registry->users[shared_registry->active_user_count].is_active = true;
            shared_registry->users[shared_registry->active_user_count].last_seen_time = time(nullptr);
            shared_registry->users[shared_registry->active_user_count].message_queue_id = user_message_queue_id;
            shared_registry->active_user_count++;
            cout << "Successfully registered user: " << current_user_id << " (" 
                 << shared_registry->active_user_count << "/" << MAX_USERS << " users)" << endl;
        } else {
            // Handle maximum user limit reached
            cerr << "ERROR: Maximum users (" << MAX_USERS << ") reached! Cannot register " << current_user_id << endl;
            vector<string> active_users_list = getActiveUsers();
            cerr << "Active users (" << active_users_list.size() << "): ";
            for (size_t i = 0; i < active_users_list.size(); i++) {
                cerr << active_users_list[i];
                if (i < active_users_list.size() - 1) cerr << ", ";
            }
            cerr << endl;
            exit(1);
        }
    }
    
    // Remove current user from the shared memory registry
    void unregisterCurrentUser() {
        for (int user_index = 0; user_index < shared_registry->active_user_count; user_index++) {
            if (strcmp(shared_registry->users[user_index].user_id, current_user_id.c_str()) == 0) {
                shared_registry->users[user_index].is_active = false;
                cout << "User " << current_user_id << " unregistered." << endl;
                break;
            }
        }
    }
    
    // Get list of currently active users (seen within last 5 seconds)
    vector<string> getActiveUsers() {
        vector<string> active_users;
        time_t current_time = time(nullptr);
        
        for (int user_index = 0; user_index < shared_registry->active_user_count; user_index++) {
            if (shared_registry->users[user_index].is_active && 
                (current_time - shared_registry->users[user_index].last_seen_time) <= 5) {
                active_users.push_back(shared_registry->users[user_index].user_id);
            } else {
                // Mark as inactive if not seen recently
                shared_registry->users[user_index].is_active = false;
            }
        }
        return active_users;
    }
    
    // Get message queue IDs of all other active users for broadcasting
    vector<pair<string, int>> getOtherUsersMessageQueues() {
        vector<pair<string, int>> other_users_queues;
        time_t current_time = time(nullptr);
        
        for (int user_index = 0; user_index < shared_registry->active_user_count; user_index++) {
            if (shared_registry->users[user_index].is_active && 
                (current_time - shared_registry->users[user_index].last_seen_time) <= 5 &&
                strcmp(shared_registry->users[user_index].user_id, current_user_id.c_str()) != 0) {
                other_users_queues.push_back(make_pair(
                    string(shared_registry->users[user_index].user_id), 
                    shared_registry->users[user_index].message_queue_id
                ));
            }
        }
        return other_users_queues;
    }
    
    // Get this user's own message queue ID
    int getMyMessageQueueID() const {
        return user_message_queue_id;
    }
    
    // Clean up users who haven't been seen recently (timeout)
    void cleanupInactiveUsers() {
        time_t current_time = time(nullptr);
        for (int user_index = 0; user_index < shared_registry->active_user_count; user_index++) {
            if (shared_registry->users[user_index].is_active && 
                (current_time - shared_registry->users[user_index].last_seen_time) > 5) {
                shared_registry->users[user_index].is_active = false;
            }
        }
    }
    
    // Update the last seen timestamp for the current user
    void updateLastSeen() {
        for (int user_index = 0; user_index < shared_registry->active_user_count; user_index++) {
            if (strcmp(shared_registry->users[user_index].user_id, current_user_id.c_str()) == 0) {
                shared_registry->users[user_index].last_seen_time = time(nullptr);
                break;
            }
        }
    }
};

// ============================================================================
// CRDT CONFLICT RESOLUTION CLASS
// ============================================================================

// Implements Conflict-Free Replicated Data Type (CRDT) merging for collaborative editing
// Handles resolution of concurrent edits to the same document regions
class CRDTMerger {
public:
    // Merge multiple operations while resolving conflicts using CRDT principles
    static vector<Update> mergeOperations(const vector<Update>& operations_to_merge) {
        if (operations_to_merge.empty()) return operations_to_merge;
        
        vector<Update> merged_operations;
        vector<bool> operation_used(operations_to_merge.size(), false);
        
        // Group operations by line number to identify potential conflicts
        map<int, vector<int>> operations_by_line;
        for (int operation_index = 0; operation_index < operations_to_merge.size(); operation_index++) {
            operations_by_line[operations_to_merge[operation_index].line_number].push_back(operation_index);
        }
        
        // Process each line separately to resolve line-specific conflicts
        for (auto& line_operations_entry : operations_by_line) {
            int line_number = line_operations_entry.first;
            vector<int>& operation_indices = line_operations_entry.second;
            
            if (operation_indices.size() == 1) {
                // Single operation on this line - no conflict, add directly
                merged_operations.push_back(operations_to_merge[operation_indices[0]]);
                operation_used[operation_indices[0]] = true;
            } else {
                // Multiple operations on same line - resolve potential conflicts
                resolveLineConflicts(operations_to_merge, operation_indices, operation_used, merged_operations);
            }
        }
        
        // Include any operations that weren't processed (shouldn't happen in normal flow)
        for (int operation_index = 0; operation_index < operations_to_merge.size(); operation_index++) {
            if (!operation_used[operation_index]) {
                merged_operations.push_back(operations_to_merge[operation_index]);
                operation_used[operation_index] = true;
            }
        }
        
        cout << "CRDT Merge: " << operations_to_merge.size() << " operations -> " 
             << merged_operations.size() << " after conflict resolution" << endl;
        return merged_operations;
    }
    
private:
    // Resolve conflicts between operations on the same line using timestamp-based resolution
    static void resolveLineConflicts(const vector<Update>& all_operations, 
                                   const vector<int>& conflicting_operation_indices,
                                   vector<bool>& operation_usage_tracker,
                                   vector<Update>& result_operations) {
        // Pair operations with their original indices for tracking
        vector<pair<Update, int>> operations_with_indices;
        for (int original_index : conflicting_operation_indices) {
            operations_with_indices.push_back({all_operations[original_index], original_index});
        }
        
        // Sort operations by timestamp (newest first) with user ID as tiebreaker
        // This establishes a deterministic conflict resolution order
        sort(operations_with_indices.begin(), operations_with_indices.end(), 
             [](const pair<Update, int>& first_operation, const pair<Update, int>& second_operation) {
            if (first_operation.first.timestamp != second_operation.first.timestamp) 
                return first_operation.first.timestamp > second_operation.first.timestamp; // Newest first
            return first_operation.first.user_id < second_operation.first.user_id; // Alphabetical tiebreaker
        });
        
        // Track which operations in this conflict group have been processed
        vector<bool> conflict_group_used(operations_with_indices.size(), false);
        
        // Process each operation in sorted order (highest priority first)
        for (int current_index = 0; current_index < operations_with_indices.size(); current_index++) {
            if (conflict_group_used[current_index]) continue;
            
            const Update& current_operation = operations_with_indices[current_index].first;
            bool found_conflict = false;
            
            // Check for conflicts with all lower-priority operations
            for (int comparison_index = current_index + 1; comparison_index < operations_with_indices.size(); comparison_index++) {
                if (conflict_group_used[comparison_index]) continue;
                
                if (current_operation.conflictsWith(operations_with_indices[comparison_index].first)) {
                    found_conflict = true;
                    // Mark conflicting operation as used (loser in conflict)
                    conflict_group_used[comparison_index] = true;
                    operation_usage_tracker[operations_with_indices[comparison_index].second] = true;
                    cout << "Conflict resolved: " << current_operation.user_id << " wins over " 
                         << operations_with_indices[comparison_index].first.user_id << " on line " << current_operation.line_number 
                         << " (columns " << current_operation.start_column << "-" << current_operation.end_column << ")" << endl;
                }
            }
            
            // Add the winning operation (survived all conflict checks)
            if (!conflict_group_used[current_index]) {
                result_operations.push_back(current_operation);
                conflict_group_used[current_index] = true;
                operation_usage_tracker[operations_with_indices[current_index].second] = true;
            }
        }
    }
};

// ============================================================================
// MAIN COLLABORATIVE EDITOR CLASS
// ============================================================================

// Orchestrates the collaborative editing session by coordinating document management,
// user registry, change detection, and conflict resolution
class CollaborativeEditor {
private:
    string user_identifier;                    // Unique ID for this user session
    Document user_document;                    // Document manager for file operations
    UserRegistry user_registry;                // User registration and communication
    
    vector<Update> pending_operations_buffer;  // Accumulates operations before merging
    atomic<bool> is_editor_running;            // Controls the main execution loop
    
    thread message_listener_thread;            // Background thread for receiving messages
    
public:
    // Constructor: Initializes all components and starts message listener
    CollaborativeEditor(const string& user_id) 
        : user_identifier(user_id), user_document(user_id), user_registry(user_id), is_editor_running(true) {
        global_editor = this;
        message_listener_thread = thread(&CollaborativeEditor::listenerThread, this);
    }
    
    // Destructor: Ensures clean shutdown of threads and resources
    ~CollaborativeEditor() {
        is_editor_running = false;
        if (message_listener_thread.joinable()) {
            message_listener_thread.join();
        }
        global_editor = nullptr;
    }
    
    // Main execution loop: Monitors document changes and manages collaboration
    void run() {
        cout << "Starting Collaborative Editor for user: " << user_identifier << endl;
        cout << "Document file: " << user_identifier << "_doc.txt" << endl;
        cout << "Monitoring for changes every " << POLL_INTERVAL << " seconds..." << endl;
        cout << "Merging after every " << OPS_BEFORE_MERGE << " operations (local + received)" << endl;
        cout << "Press Ctrl+C to exit" << endl << endl;
        
        displayCurrentState();
        sleep(1);  // Brief pause for system initialization
        
        // Main collaboration loop
        while (is_editor_running) {
            // Maintain user presence and clean up inactive users
            user_registry.updateLastSeen();
            user_registry.cleanupInactiveUsers();
            
            // Check for local document changes
            if (user_document.hasChanged()) {
                vector<Update> detected_changes = user_document.detectChanges();
                if (!detected_changes.empty()) {
                    // Process and share each detected change
                    for (const auto& change : detected_changes) {
                        cout << "LOCAL: " << formatChangeMessage(change) << endl;
                    }
                    
                    // Broadcast changes to other users and buffer for merging
                    broadcastOperations(detected_changes);
                    addToOperationsBuffer(detected_changes);
                }
            }
            
            // Check if enough operations have accumulated to trigger merging
            checkAndMerge();
            displayStatus();
            sleep(POLL_INTERVAL);  // Wait before next poll cycle
        }
    }
    
    // Add new operations to the buffer for future merging
    void addToOperationsBuffer(const vector<Update>& new_operations) {
        pending_operations_buffer.insert(pending_operations_buffer.end(), new_operations.begin(), new_operations.end());
        cout << "Operations buffer: " << pending_operations_buffer.size() << "/" << OPS_BEFORE_MERGE << endl;
    }
    
    // Send operations to all other active users in the session
    void broadcastOperations(const vector<Update>& operations_to_broadcast) {
        vector<pair<string, int>> other_users_queues = user_registry.getOtherUsersMessageQueues();
        if (other_users_queues.empty()) {
            cout << "No other active users to broadcast to." << endl;
            return;
        }
        
        cout << "Broadcasting " << operations_to_broadcast.size() << " operations to " 
             << other_users_queues.size() << " users..." << endl;
        
        // Convert each operation to a message and send to all other users
        for (const auto& operation : operations_to_broadcast) {
            Message operation_message = operation.toMessage(user_identifier);
            
            for (size_t user_index = 0; user_index < other_users_queues.size(); user_index++) {
                const string& target_user = other_users_queues[user_index].first;
                int target_queue_id = other_users_queues[user_index].second;
                
                if (msgsnd(target_queue_id, &operation_message, sizeof(Message) - sizeof(long), IPC_NOWAIT) == -1) {
                    cerr << "Failed to send message to user " << target_user << endl;
                }
            }
        }
        
        cout << "Broadcast completed." << endl;
    }
    
    // Background thread function: Listens for incoming messages from other users
    void listenerThread() {
        int my_message_queue_id = user_registry.getMyMessageQueueID();
        
        while (is_editor_running) {
            Message incoming_message;
            ssize_t receive_result = msgrcv(my_message_queue_id, &incoming_message, 
                                          sizeof(Message) - sizeof(long), 0, IPC_NOWAIT);
            
            if (receive_result > 0) {
                Update received_operation = Update::fromMessage(incoming_message);
                
                cout << "RECEIVED from " << incoming_message.sender_id << ": " 
                     << formatChangeMessage(received_operation) << endl;
                
                // Add received operation to buffer for merging
                vector<Update> received_operations = {received_operation};
                addToOperationsBuffer(received_operations);
            }
            
            // Brief sleep to prevent excessive CPU usage
            this_thread::sleep_for(chrono::milliseconds(100));
        }
    }
    
    // Check if enough operations have accumulated and trigger merging if so
    void checkAndMerge() {
        if (pending_operations_buffer.size() >= OPS_BEFORE_MERGE) {
            cout << "\n=== CRDT MERGE TRIGGERED ===" << endl;
            cout << "Merging " << pending_operations_buffer.size() << " operations..." << endl;
            
            // Resolve conflicts and merge operations
            vector<Update> merged_operations = CRDTMerger::mergeOperations(pending_operations_buffer);
            
            if (!merged_operations.empty()) {
                cout << "Applying " << merged_operations.size() << " merged operations to document..." << endl;
                
                // Generate and save new document content
                vector<string> updated_content = user_document.generateDocument(merged_operations);
                user_document.saveContent(updated_content);
                user_document.display();
                cout << "Merge completed. Document updated." << endl;
            }
            
            // Clear buffer after successful merge
            pending_operations_buffer.clear();
            cout << "Operations buffer cleared." << endl;
        }
    }
    
    // Format a change operation into a human-readable string for logging
    string formatChangeMessage(const Update& change_operation) {
        stringstream message_stream;
        message_stream << "Change detected: Line " << change_operation.line_number << ", columns " 
           << change_operation.start_column << "-" << change_operation.end_column << ", \"" 
           << change_operation.old_content << "\" → \"" << change_operation.new_content << "\"";
        return message_stream.str();
    }
    
    // Display initial state including document content and active users
    void displayCurrentState() {
        user_document.display();
        
        vector<string> active_users = user_registry.getActiveUsers();
        cout << "Active users: ";
        if (active_users.empty()) {
            cout << "None";
        } else {
            for (size_t user_index = 0; user_index < active_users.size(); user_index++) {
                cout << active_users[user_index];
                if (user_index < active_users.size() - 1) cout << ", ";
            }
        }
        cout << endl;
        
        cout << "Monitoring for changes..." << endl;
    }
    
    // Display current status including active users and operation buffer state
    void displayStatus() {
        vector<string> active_users = user_registry.getActiveUsers();
        cout << "Active users: ";
        if (active_users.empty()) {
            cout << "None";
        } else {
            for (size_t user_index = 0; user_index < active_users.size(); user_index++) {
                cout << active_users[user_index];
                if (user_index < active_users.size() - 1) cout << ", ";
            }
        }
        cout << " | Operations buffer: " << pending_operations_buffer.size() << "/" << OPS_BEFORE_MERGE << endl;
        
        cout << "Monitoring for changes..." << endl;
    }
};

// ============================================================================
// SIGNAL HANDLER FOR GRACEFUL APPLICATION SHUTDOWN
// ============================================================================

// Handles interrupt signals (like Ctrl+C) to ensure clean termination
// This function is called when the user sends an interrupt signal to the application
void signalHandler(int signal_number) {
    cout << "\nShutting down editor..." << endl;
    
    // The global_editor pointer allows for any necessary cleanup operations
    // before termination. Additional cleanup logic could be added here if needed.
    
    // Exit with the received signal number to maintain proper process termination
    exit(signal_number);
}

// ============================================================================
// APPLICATION ENTRY POINT AND MAIN EXECUTION FLOW
// ============================================================================

// Main function: Initializes and runs the collaborative editor application
// Handles command-line arguments, signal setup, and error management
int main(int argument_count, char* argument_values[]) {
    // Validate command-line arguments
    if (argument_count != 2) {
        cerr << "Usage: " << argument_values[0] << " <user_id>" << endl;
        cerr << "Please provide a unique user identifier as the first argument." << endl;
        return 1;  // Return error code for invalid usage
    }
    
    // Extract user identifier from command-line arguments
    string user_identifier = argument_values[1];
    
    // Register signal handler for graceful shutdown on Ctrl+C
    signal(SIGINT, signalHandler);
    
    try {
        // Create and start the collaborative editor session
        CollaborativeEditor editor_instance(user_identifier);
        editor_instance.run();  // This blocks until the editor exits
        
    } catch (const exception& error) {
        // Handle any exceptions that occur during editor initialization or execution
        cerr << "Error: " << error.what() << endl;
        return 1;  // Return error code for runtime failures
    }
    
    // Successful execution - return normal exit code
    return 0;
}