package com.example.ui

import android.annotation.SuppressLint
import android.app.Application
import android.graphics.Bitmap
import android.os.Build
import android.speech.tts.TextToSpeech
import android.speech.tts.Voice
import java.util.Locale
import android.util.Base64
import android.util.Log
import androidx.lifecycle.AndroidViewModel
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.viewModelScope
import com.example.data.AppDatabase
import com.example.data.RetrofitClient
import com.example.data.SettingsStore
import com.example.model.*
import com.example.ui.components.sanitizeLatex
import com.example.utils.ErrorMapper
import com.example.utils.ErrorMessages
import com.example.utils.PointsCalculator
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.Dispatchers
import kotlin.math.roundToInt
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.sync.*
import kotlinx.serialization.json.*
import retrofit2.HttpException
import java.io.ByteArrayOutputStream
import java.security.MessageDigest
import java.text.SimpleDateFormat
import java.time.Instant
import java.time.Duration
import java.util.*

class MainViewModel(application: Application) : AndroidViewModel(application), TextToSpeech.OnInitListener {

    private val savedStateHandle = SavedStateHandle()
    private val currentAiTestSessionKey = "current_ai_test_session_id"
    private val finishedAiTestSessionIds = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()

    var currentAiTestSessionId: String
        get() = savedStateHandle[currentAiTestSessionKey] ?: ""
        set(value) {
            savedStateHandle[currentAiTestSessionKey] = value
        }

    private val database = AppDatabase.getDatabase(application)
    private val settingsStore = SettingsStore(application)
    private val sessionRestoreComplete = kotlinx.coroutines.flow.MutableStateFlow(false)

    private var tts: TextToSpeech? = null
    private var isTtsReady = false
    private var curriculumJob: Job? = null

    // --- State from SettingsStore (Flows) ---
    val geminiApiKey = settingsStore.geminiApiKey
    val socraticMode = settingsStore.socraticMode
    val country = settingsStore.country
    val governorate = settingsStore.governorate
    val grade = settingsStore.grade
    val subject = settingsStore.subject
    val unit = settingsStore.unit
    val supabaseToken = settingsStore.supabaseToken
    val userId: Flow<String> = settingsStore.supabaseUserId
    val userRole = settingsStore.userRole
    val userName = settingsStore.userName
    val userEmail = settingsStore.userEmail
    val rememberMe = settingsStore.rememberMe
    val isRealSession = settingsStore.isRealSession
    val themeMode = settingsStore.themeMode

    val savedLessons = database.lessonDao().getAllLessons()

    private val pendingSyncDao = database.pendingSyncDao()
    private val syncMutex = kotlinx.coroutines.sync.Mutex()
    val pendingSyncCount: StateFlow<Int> = userId.flatMapLatest { uId ->
        if (uId.isBlank()) flowOf(0) else pendingSyncDao.getPendingCountFlow(uId)
    }.stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), 0)

    // --- UI State ---
    private val _isLoading = MutableStateFlow(false)
    val isLoading = _isLoading.asStateFlow()

    private val _messages = MutableStateFlow<List<ChatMessage>>(
        listOf(ChatMessage(text = "أهلاً بك! أنا الأستاذ نبراس الذكي. كيف أساعدك اليوم؟", isFromUser = false))
    )
    val messages = _messages.asStateFlow()

    private val _authMessage = MutableStateFlow<String?>(null)
    val authMessage = _authMessage.asStateFlow()

    private val _isSessionExpired = MutableStateFlow(false)
    val isSessionExpired = _isSessionExpired.asStateFlow()

    private val _trainingError = MutableStateFlow<String?>(null)
    val trainingError: StateFlow<String?> = _trainingError.asStateFlow()

    private val _familyError = MutableStateFlow<String?>(null)
    val familyError: StateFlow<String?> = _familyError.asStateFlow()

    private val _quizError = MutableStateFlow<String?>(null)
    val quizError: StateFlow<String?> = _quizError.asStateFlow()

    // --- Curriculum Metadata ---
    private val _newCountries = MutableStateFlow<List<NewCountry>>(emptyList())
    val newCountries = _newCountries.asStateFlow()

    private val _newGradeLevels = MutableStateFlow<List<NewGradeLevel>>(emptyList())
    val newGradeLevels = _newGradeLevels.asStateFlow()

    private val _newSubjects = MutableStateFlow<List<NewSubject>>(emptyList())
    val newSubjects = _newSubjects.asStateFlow()

    private val _newUnits = MutableStateFlow<List<NewUnit>>(emptyList())
    val newUnits = _newUnits.asStateFlow()

    private val _isCurriculumUsingCache = MutableStateFlow(false)
    val isCurriculumUsingCache = _isCurriculumUsingCache.asStateFlow()

    val availableGrades = MutableStateFlow(listOf("الثالث الثانوي العلمي (البكالوريا)")).asStateFlow()
    val availableSubjects = MutableStateFlow(listOf("الرياضيات", "الفيزياء", "الكيمياء")).asStateFlow()
    private val _availableUnitsList = MutableStateFlow<List<String>>(emptyList())
    val availableUnits = _availableUnitsList.asStateFlow()

    val currentUnitId: StateFlow<String?> = combine(_newUnits, unit) { units, name ->
        val id = resolveCurrentUnitId(units, name)
        if (id == null && name.isNotBlank() && units.isNotEmpty()) {
            Log.w("UNIT_DEBUG", "currentUnitId: could not resolve ID for name='$name'")
        }
        id
    }.stateIn(viewModelScope, SharingStarted.WhileSubscribed(5000), null)

    // --- Progress & Points ---
    private val _unitProgressMap = MutableStateFlow<Map<String, NewStudentUnitProgress>>(emptyMap())
    val unitProgressMap = _unitProgressMap.asStateFlow()

    @kotlinx.serialization.Serializable
    data class UnitPointsSummary(
        val lessonPoints: Int = 0,
        val exercisePoints: Int = 0,
        val familyBonusPoints: Int = 0,
        val quizPoints: Int = 0,
        val totalPoints: Int = 0,
        val completedLessons: Int = 0,
        val totalLessons: Int = 0,
        val completedPractice: Int = 0,
        val totalPractice: Int = 0
    )

    private data class UnitPointsBreakdown(
        val exercisePoints: Int,
        val familyBonusPoints: Int,
        val quizPoints: Int
    )

    private val _unitPointsSummaryMap = MutableStateFlow<Map<String, UnitPointsSummary>>(emptyMap())
    val unitPointsSummaryMap = _unitPointsSummaryMap.asStateFlow()

    private val _unitLessonsCountMap = MutableStateFlow<Map<String, Int>>(emptyMap())
    val unitLessonsCountMap = _unitLessonsCountMap.asStateFlow()

    private val _unitTheorySectionIdsMap = MutableStateFlow<Map<String, Set<String>>>(emptyMap())
    val unitTheorySectionIdsMap = _unitTheorySectionIdsMap.asStateFlow()

    private val _unitPracticeSectionIdsMap = MutableStateFlow<Map<String, Set<String>>>(emptyMap())
    val unitPracticeSectionIdsMap = _unitPracticeSectionIdsMap.asStateFlow()

    private val _curriculumError = MutableStateFlow<String?>(null)
    val curriculumError = _curriculumError.asStateFlow()

    private val _unitSubmenuError = MutableStateFlow<String?>(null)
    val unitSubmenuError = _unitSubmenuError.asStateFlow()

    private val _unitSubmenuCacheMap = MutableStateFlow<Map<String, CachedUnitSubmenu>>(emptyMap())
    val unitSubmenuCacheMap = _unitSubmenuCacheMap.asStateFlow()

    private val _userUnitSummariesCacheMap = MutableStateFlow<Map<String, UnitPointsSummary>>(emptyMap())
    val userUnitSummariesCacheMap = _userUnitSummariesCacheMap.asStateFlow()

    private val _isCurriculumLoading = MutableStateFlow(false)
    val isCurriculumLoading: StateFlow<Boolean> = _isCurriculumLoading.asStateFlow()

    // --- Unit Details State ---
    private val _unitLessons = MutableStateFlow<List<NewLessonSection>>(emptyList())
    val unitLessons = _unitLessons.asStateFlow()

    private val _unitMindMap = MutableStateFlow<NewUnitMindMap?>(null)
    val unitMindMap = _unitMindMap.asStateFlow()

    private val _unitReview = MutableStateFlow<NewUnitComprehensiveReview?>(null)
    val unitReview = _unitReview.asStateFlow()

    private val _unitQuiz = MutableStateFlow<NewUnitQuiz?>(null)
    val unitQuiz = _unitQuiz.asStateFlow()

    private val _unitProgress = MutableStateFlow<NewStudentUnitProgress?>(null)
    val unitProgress = _unitProgress.asStateFlow()

    private val _exerciseAttemptsMap = MutableStateFlow<Map<String, NewStudentExerciseAttempt>>(emptyMap())
    val exerciseAttemptsMap = _exerciseAttemptsMap.asStateFlow()

    private val _lessonPracticePoints = MutableStateFlow<Map<String, Int>>(emptyMap())
    val lessonPracticePoints = _lessonPracticePoints.asStateFlow()

    private val _lastPosition = MutableStateFlow<LastPosition?>(null)
    val lastPosition = _lastPosition.asStateFlow()

    // --- Training State ---
    private val _currentExerciseId = MutableStateFlow<String?>(null)
    private val _trainingExercise = MutableStateFlow<NewLessonSectionExercise?>(null)
    val trainingExercise = _trainingExercise.asStateFlow()
    private val _exerciseStations = MutableStateFlow<List<NewExerciseStation>>(emptyList())
    val exerciseStations = _exerciseStations.asStateFlow()
    private val _currentStationIndex = MutableStateFlow(0)
    val currentStationIndex = _currentStationIndex.asStateFlow()
    private val _trainingPoints = MutableStateFlow(0)
    val trainingPoints = _trainingPoints.asStateFlow()
    private val _exerciseResult = MutableStateFlow<NewStudentExerciseAttempt?>(null)
    val exerciseResult = _exerciseResult.asStateFlow()
    private val _selectedChoiceIndex = MutableStateFlow<Int?>(null)
    val selectedChoiceIndex = _selectedChoiceIndex.asStateFlow()
    private val _isAnswerSubmitted = MutableStateFlow(false)
    val isAnswerSubmitted = _isAnswerSubmitted.asStateFlow()
    private val _isCurrentStationSkipped = MutableStateFlow(false)
    val isCurrentStationSkipped = _isCurrentStationSkipped.asStateFlow()
    private val _stationHintLevels = MutableStateFlow<Map<Int, Int>>(emptyMap())
    val stationHintLevels = _stationHintLevels.asStateFlow()
    private val _stationSkips = MutableStateFlow<Set<Int>>(emptySet())
    val stationSkips = _stationSkips.asStateFlow()
    private val _stationCorrectness = MutableStateFlow<Map<Int, Boolean>>(emptyMap())

    // --- Forum State ---
    private val _forumPosts = MutableStateFlow<List<ForumPost>>(emptyList())
    val forumPosts = _forumPosts.asStateFlow()
    private val _selectedPost = MutableStateFlow<ForumPost?>(null)
    val selectedPost = _selectedPost.asStateFlow()
    private val _currentReplies = MutableStateFlow<List<ForumReply>>(emptyList())
    val currentReplies = _currentReplies.asStateFlow()
    private val _forumBanned = MutableStateFlow(false)
    val forumBanned = _forumBanned.asStateFlow()
    private val _forumMessage = MutableStateFlow<String?>(null)
    val forumMessage = _forumMessage.asStateFlow()

    // --- Admin State ---
    private val _adminMessage = MutableStateFlow<String?>(null)
    val adminMessage = _adminMessage.asStateFlow()
    private val _studentUsers = MutableStateFlow<List<AdminUserRecord>>(emptyList())
    val studentUsers = _studentUsers.asStateFlow()
    private val _adminQuestionBanks = MutableStateFlow<List<AdminQuestionBankSummary>>(emptyList())
    val adminQuestionBanks = _adminQuestionBanks.asStateFlow()

    // --- Fetch helpers ---
    private val _exerciseFamilies = MutableStateFlow<List<NewExerciseFamily>>(emptyList())
    val exerciseFamilies = _exerciseFamilies.asStateFlow()
    private val _familyExercises = MutableStateFlow<List<NewLessonSectionExercise>>(emptyList())
    val familyExercises = _familyExercises.asStateFlow()
    private val _allUnitExercises = MutableStateFlow<List<NewLessonSectionExercise>>(emptyList())
    val allUnitExercises = _allUnitExercises.asStateFlow()
    private val _exerciseStationsCache = MutableStateFlow<Map<String, List<NewExerciseStation>>>(emptyMap())
    val exerciseStationsCache = _exerciseStationsCache.asStateFlow()

    // UI helper: keep the first attempt per exercise to display 'first vs last' in headers
    private val _exerciseFirstAttemptsMap = MutableStateFlow<Map<String, NewStudentExerciseAttempt>>(emptyMap())
    val exerciseFirstAttemptsMap = _exerciseFirstAttemptsMap.asStateFlow()

    private val _quizQuestions = MutableStateFlow<List<NewUnitQuizQuestion>>(emptyList())
    val quizQuestions = _quizQuestions.asStateFlow()
    private val _lessonDetailUiState = MutableStateFlow<LessonDetailUiState>(LessonDetailUiState.Loading)
    val lessonDetailUiState = _lessonDetailUiState.asStateFlow()

    private val _availableTests = MutableStateFlow<List<NewTest>>(emptyList())
    val availableTests: StateFlow<List<NewTest>> = _availableTests.asStateFlow()

    private val _currentTestSections = MutableStateFlow<List<NewTestSection>>(emptyList())
    val currentTestSections: StateFlow<List<NewTestSection>> = _currentTestSections.asStateFlow()

    private val _currentTestQuestionsBySection = MutableStateFlow<Map<String, List<NewTestQuestion>>>(emptyMap())
    val currentTestQuestionsBySection: StateFlow<Map<String, List<NewTestQuestion>>> = _currentTestQuestionsBySection.asStateFlow()

    private val _testContentError = MutableStateFlow<String?>(null)
    val testContentError: StateFlow<String?> = _testContentError.asStateFlow()

    private val _currentTestAttempt = MutableStateFlow<NewStudentTestAttempt?>(null)
    val currentTestAttempt: StateFlow<NewStudentTestAttempt?> = _currentTestAttempt.asStateFlow()

    private val _pastPapers = MutableStateFlow<List<NewPastPaper>>(emptyList())
    val pastPapers: StateFlow<List<NewPastPaper>> = _pastPapers.asStateFlow()

    private val _pastPaperQuestions = MutableStateFlow<List<NewPastPaperQuestion>>(emptyList())
    val pastPaperQuestions: StateFlow<List<NewPastPaperQuestion>> = _pastPaperQuestions.asStateFlow()

    // --- AI Test Generation (Phase 1) ---
    private val _aiTestGenState = MutableStateFlow<AiTestGenState>(AiTestGenState.Idle)
    val aiTestGenState: StateFlow<AiTestGenState> = _aiTestGenState.asStateFlow()
    private val _currentAiTest = MutableStateFlow<AiTestSessionUi?>(null)
    val currentAiTest: StateFlow<AiTestSessionUi?> = _currentAiTest.asStateFlow()
    private var aiTestJob: kotlinx.coroutines.Job? = null

    private val _unitBankCounts = MutableStateFlow<Map<String, Int>>(emptyMap())
    val unitBankCounts: StateFlow<Map<String, Int>> = _unitBankCounts.asStateFlow()

    private val _hideAskNibrasFab = MutableStateFlow(false)
    val hideAskNibrasFab: StateFlow<Boolean> = _hideAskNibrasFab.asStateFlow()

    fun setHideAskNibrasFab(hide: Boolean) {
        _hideAskNibrasFab.value = hide
    }

    fun fetchUnitBankCounts() {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                val units = _newUnits.value
                val counts = mutableMapOf<String, Int>()
                for (u in units) {
                    try {
                        val banks = RetrofitClient.apiService.getNewQuestionBanks(
                            "$url/rest/v1/NewQuestionBanks", key, auth,
                            unitIdFilter = "eq.${u.id}", isPublished = "eq.true", select = "id"
                        )
                        val bankIds = banks.map { it.id }
                        if (bankIds.isNotEmpty()) {
                            val items = RetrofitClient.apiService.getNewQuestionBankItems(
                                "$url/rest/v1/NewQuestionBankItems", key, auth,
                                bankIdFilter = "in.(${bankIds.joinToString(",")})", select = "id,correct_index"
                            )
                            val validCount = items.count { it.correct_index != null }
                            counts[u.id] = validCount
                        } else {
                            counts[u.id] = 0
                        }
                    } catch (_: Exception) {
                        counts[u.id] = 0
                    }
                }
                _unitBankCounts.value = counts
            } catch (_: Exception) {}
        }
    }

    fun resetAiTestGeneration() { _aiTestGenState.value = AiTestGenState.Idle }

    fun cancelAiTestSession(sessionId: String) {
        val effectiveId = if (sessionId.isBlank()) currentAiTestSessionId else sessionId
        if (effectiveId.isNotBlank()) {
            Log.d("SESSION_DEBUG", "cancelled id=$effectiveId")
            currentAiTestSessionId = effectiveId
        }
        if (_currentAiTest.value?.sessionId == effectiveId) {
            _currentAiTest.value = null
        }
    }

    fun clearAiTestState() {
        _currentAiTest.value = null
        currentAiTestSessionId = ""
        _aiTestGenState.value = AiTestGenState.Idle
    }

    fun clearTest() = clearAiTestState()

    fun cancelAiTestGeneration() {
        aiTestJob?.cancel()
        aiTestJob = null
        _aiTestGenState.value = AiTestGenState.Idle
    }

    private fun buildAiTestSessionPatch(
        questions: List<GeneratedQuestion>,
        userAnswers: Map<Int, Int>,
        flaggedQuestions: Map<Int, Boolean>,
        durationSeconds: Long,
        score: Int
    ): JsonObject {
        val answersJson = buildJsonObject {
            put("answers", buildJsonArray {
                questions.forEachIndexed { idx, q ->
                    val selected = userAnswers[idx]
                    val correct = if (selected == null) null else selected == q.correctIndex
                    add(buildJsonObject {
                        put("id", q.id)
                        put("topic", q.conceptText)
                        put("difficulty", when (q.difficultyTag) {
                            "سهل" -> 1
                            "متوسط" -> 2
                            "صعب" -> 3
                            "مهارات عليا" -> 4
                            else -> 2
                        })
                        put("selected", selected?.let { JsonPrimitive(it) } ?: JsonNull)
                        put("correct", if (correct == null) JsonNull else JsonPrimitive(correct))
                        put("flagged", flaggedQuestions[idx] == true)
                    })
                }
            })
        }
        val submittedAt = Instant.now().toString()
        val durationMinutes = ((durationSeconds + 59L) / 60L).coerceAtLeast(1L).toInt()
        return buildJsonObject {
            put("answers_json", answersJson)
            put("score", score)
            put("submitted_at", submittedAt)
            put("duration_minutes", durationMinutes)
        }
    }

    fun finishAiTestSession(
        sessionId: String,
        questions: List<GeneratedQuestion>,
        userAnswers: Map<Int, Int>,
        flaggedQuestions: Map<Int, Boolean>,
        timedOut: Boolean,
        durationSeconds: Long,
        solutionsUnlocked: Boolean
    ) {
        if (sessionId.isBlank() || !finishedAiTestSessionIds.add(sessionId)) return
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val uid = userId.first()
                if (uid.isBlank()) return@launch
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                val totalQuestions = questions.size
                val correctCount = questions.indices.count { idx -> userAnswers[idx] == questions[idx].correctIndex }
                val score = if (totalQuestions == 0) 0 else ((correctCount * 100.0) / totalQuestions).roundToInt()
                val patch = buildAiTestSessionPatch(
                    questions = questions,
                    userAnswers = userAnswers,
                    flaggedQuestions = flaggedQuestions,
                    durationSeconds = durationSeconds,
                    score = score
                )
                val finalUrl = "$url/rest/v1/ai_generated_test_sessions?id=eq.$sessionId&user_id=eq.$uid"
                try {
                    Log.d(
                        "ACHIEVE_DEBUG",
                        "finish_patch request session_id=$sessionId questions=${questions.size} answered=${userAnswers.size} filter=id,user_id"
                    )
                    val response = RetrofitClient.apiService.updateAiTestSession(
                        url = finalUrl,
                        apiKey = key,
                        auth = auth,
                        patch = patch
                    )
                    Log.d("ACHIEVE_DEBUG", "finish_patch response_code=${response.code()} successful=${response.isSuccessful}")
                    if (response.isSuccessful) {
                        currentAiTestSessionId = sessionId
                    } else {
                        val errorBody = try { response.errorBody()?.string().orEmpty().take(1200) } catch (_: Exception) { "" }
                        Log.d("ACHIEVE_DEBUG", "finish_patch error_code=${response.code()} error_body=$errorBody")
                        settingsStore.enqueueFailedAiTestPatch(sessionId, patch)
                    }
                } catch (e: kotlinx.coroutines.CancellationException) {
                    throw e
                } catch (e: Exception) {
                    Log.d("ACHIEVE_DEBUG", "finish_patch failed error=${e.javaClass.simpleName}")
                    try {
                        settingsStore.enqueueFailedAiTestPatch(sessionId, patch)
                    } catch (e: kotlinx.coroutines.CancellationException) {
                        throw e
                    } catch (_: Exception) {
                    }
                }
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (_: Exception) {
            }
        }
    }

    suspend fun retryQueuedAiTestPatches() {
        val queued = settingsStore.getQueuedAiTestPatches()
        if (queued.isEmpty()) return
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        val uid = userId.first()
        for ((sessionId, payloadJson) in queued.entries) {
            try {
                val obj = Json.parseToJsonElement(payloadJson).jsonObject
                RetrofitClient.apiService.updateAiTestSession(
                    url = "$url/rest/v1/ai_generated_test_sessions?id=eq.$sessionId&user_id=eq.$uid",
                    apiKey = key,
                    auth = auth,
                    patch = obj
                ).also { response ->
                    if (!response.isSuccessful) throw HttpException(response)
                }
                settingsStore.clearQueuedAiTestPatch(sessionId)
            } catch (e: Exception) {
                Log.e("SESSION_DEBUG", "retry queued patch failed id=$sessionId", e)
            }
        }
    }

    fun startAiTestGeneration(config: AiTestConfig) {
        cancelAiTestGeneration()
        _aiTestGenState.value = AiTestGenState.Working("جاري البدء...", 0)
        aiTestJob = viewModelScope.launch(Dispatchers.IO) {
            val t0 = System.currentTimeMillis()
            try {
                val session = generateAiTest(config) { stage, pct -> _aiTestGenState.value = AiTestGenState.Working(stage, pct) }
                _currentAiTest.value = session
                _aiTestGenState.value = AiTestGenState.Success
                Log.d("AITEST_DEBUG", "DONE in ${(System.currentTimeMillis() - t0) / 1000}s: ${session.questions.size} questions (critical=${session.criticalCount}, coverage=${session.coverageCount}) saved=${session.savedToServer}")
            } catch (e: kotlinx.coroutines.CancellationException) {
                Log.d("AITEST_DEBUG", "Test generation job cancelled gracefully.")
                throw e
            } catch (e: AiTestException) {
                Log.e("AITEST_DEBUG", "Generation failed: ${e.message}")
                _aiTestGenState.value = AiTestGenState.Error(e.message ?: "تعذر توليد الاختبار.")
            } catch (e: Exception) {
                Log.e("AITEST_DEBUG", "Unexpected failure: ${e.message}", e)
                _aiTestGenState.value = AiTestGenState.Error("حدث خطأ غير متوقع أثناء توليد الاختبار، حاول مجدداً.")
            } catch (e: Throwable) {
                Log.e("AITEST_DEBUG", "Unexpected failure: ${e.message}", e)
                _aiTestGenState.value = AiTestGenState.Error(ErrorMessages.userMessage(ErrorMapper.toAppError(e)))
            }
        }
    }

    private suspend fun generateAiTest(config: AiTestConfig, onStage: (String, Int) -> Unit): AiTestSessionUi = kotlinx.coroutines.coroutineScope {
        val tStart = System.currentTimeMillis()
        val subjectName = subject.first()
        val scopeUnits = if (config.isWholeSubject) _newUnits.value else _newUnits.value.filter { it.id in config.unitIds }
        if (scopeUnits.isEmpty()) throw AiTestException("اختر وحدة واحدة على الأقل.")
        val unitIds = scopeUnits.map { it.id }

        onStage("جاري جمع أسئلة الاختبار من قواعد البيانات المعتمدة...", 20)
        val rawPool = loadQuestionPool(unitIds)
        val pool = deduplicatePool(rawPool)
        if (pool.isEmpty()) {
            throw AiTestException("لا توجد أسئلة متوفرة في النطاق المختار.")
        }

        // 1. Triage by Selected Difficulty Levels
        val targetDiffInts = mutableSetOf<Int>()
        val isMixed = config.difficulty == "الكل" || config.selectedDifficulties.isEmpty() || config.selectedDifficulties.contains("الكل")
        val diffList = if (config.selectedDifficulties.isNotEmpty()) config.selectedDifficulties else listOf(config.difficulty)
        for (d in diffList) {
            if (d == "الكل" || d == "جميع المستويات" || d == "all") {
                targetDiffInts.addAll(listOf(1, 2, 3, 4))
            } else {
                mapDifficulty(d)?.let { targetDiffInts.add(it) }
            }
        }
        if (targetDiffInts.isEmpty()) targetDiffInts.addAll(listOf(1, 2, 3, 4))

        val diffFilteredPool = if (isMixed) {
            pool.filter { it.difficulty == null || it.difficulty in targetDiffInts }
        } else {
            pool.filter { it.difficulty != null && it.difficulty in targetDiffInts }
        }

        // 2. Repetition Avoidance using DataStore
        val shownRaw = settingsStore.shownQuestionIds.first()
        val shownSet = shownRaw.split(",").map { it.trim() }.filter { it.isNotBlank() }.toSet()
        val unshownPool = diffFilteredPool.filter { "${it.source}:${it.sourceId}" !in shownSet }
        val shownPool = diffFilteredPool.filter { "${it.source}:${it.sourceId}" in shownSet }

        val targetTotal = config.questionCount
        val candidatePool = if (unshownPool.size >= targetTotal) {
            unshownPool
        } else {
            unshownPool + shownPool
        }

        // 3. Focus on Critical Concepts (if enabled)
        val criticalTopicsNorm = mutableListOf<String>()
        if (config.focusCriticalConcepts) {
            for (u in scopeUnits) {
                try {
                    val crits = computeCriticalConceptsForUnit(u.id, u.name)
                    crits.filter { it.severity == com.example.model.ConceptSeverity.HIGH || it.severity == com.example.model.ConceptSeverity.MEDIUM }.forEach {
                        criticalTopicsNorm.add(normalizeTextForDedup(it.conceptText))
                    }
                } catch (e: Exception) {
                    Log.w("AI_TEST_DEBUG", "Failed to compute critical concepts for ${u.id}: ${e.message}")
                }
            }
        }

        val (critCandidates, genCandidates) = if (config.focusCriticalConcepts && criticalTopicsNorm.isNotEmpty()) {
            candidatePool.partition { q ->
                val qTopicNorm = normalizeTextForDedup(q.topic ?: "")
                qTopicNorm.isNotBlank() && criticalTopicsNorm.any { c -> qTopicNorm.contains(c) || c.contains(qTopicNorm) }
            }
        } else {
            Pair(emptyList<PoolQuestion>(), candidatePool)
        }

        val targetCrit = if (config.focusCriticalConcepts && criticalTopicsNorm.isNotEmpty()) {
            kotlin.math.round(targetTotal * 0.6).toInt().coerceAtMost(targetTotal)
        } else 0
        val targetGen = targetTotal - targetCrit

        val selectedCrit = critCandidates.shuffled().take(targetCrit)
        val critDeficit = targetCrit - selectedCrit.size
        val selectedGen = genCandidates.shuffled().take(targetGen + critDeficit)
        val genDeficit = (targetGen + critDeficit) - selectedGen.size

        val extraCrit = if (genDeficit > 0 && critCandidates.size > selectedCrit.size) {
            critCandidates.filter { it !in selectedCrit }.shuffled().take(genDeficit)
        } else emptyList()

        val selectedPoolQuestions = (selectedCrit + selectedGen + extraCrit).distinctBy { "${it.source}:${it.sourceId}" }.take(targetTotal)

        if (selectedPoolQuestions.isEmpty()) {
            throw AiTestException("لا توجد أسئلة مطابقة للخيارات المحددة.")
        }

        selectedPoolQuestions.forEach { q ->
            Log.d("AI_TEST_DEBUG", "Selected Question id=${q.sourceId}, solutionLen=${q.explanation?.length ?: 0}, aiGuidanceLen=${q.aiGuidance?.length ?: 0}")
        }

        val availabilityWarning = if (selectedPoolQuestions.size < targetTotal && !isMixed && targetDiffInts.size == 1) {
            "المتاح ${selectedPoolQuestions.size} سؤالاً بهذا المستوى لهذه الوحدة"
        } else null


        if (selectedPoolQuestions.size < targetTotal) {
            Log.d("AI_TEST_DEBUG", "Available questions (${selectedPoolQuestions.size}) < requested ($targetTotal). Building with available questions.")
        }

        // Save shown question IDs to DataStore
        val newlyShown = selectedPoolQuestions.map { "${it.source}:${it.sourceId}" }
        val updatedShownList = (shownSet.toList() + newlyShown).takeLast(500).joinToString(",")
        settingsStore.saveShownQuestionIds(updatedShownList)

        // 4. Transform to GeneratedQuestion (shuffle options & update correctIndex)
        val finalGeneratedQuestions = selectedPoolQuestions.map { q ->
            val indexedOpts = q.options.mapIndexed { idx, opt -> opt to (idx == q.correctIndex) }.shuffled()
            val newOpts = indexedOpts.map { it.first }
            val newCorrIdx = indexedOpts.indexOfFirst { it.second }.coerceAtLeast(0)
            GeneratedQuestion(
                id = java.util.UUID.randomUUID().toString(),
                source = q.source,
                conceptText = q.topic ?: "عام",
                unitId = q.unitId,
                kind = if (criticalTopicsNorm.isNotEmpty() && normalizeTextForDedup(q.topic ?: "").let { t -> criticalTopicsNorm.any { c -> t.contains(c) || c.contains(t) } }) "concept" else "general",
                stem = q.text,
                choices = newOpts,
                correctIndex = newCorrIdx,
                explanation = q.explanation ?: "لا يوجد شرح تفصيلي.",
                reasoningSteps = 0,
                difficultyTag = when (q.difficulty) { 1 -> "سهل"; 2 -> "متوسط"; 3 -> "صعب"; 4 -> "مهارات عليا"; else -> "متوسط" },
                sourceId = q.sourceId,
                svgCode = q.svgCode
            )
        }

        val bySource = finalGeneratedQuestions.groupBy { it.source }.mapValues { it.value.size }
        val byDiff = finalGeneratedQuestions.groupBy { it.difficultyTag }.mapValues { it.value.size }
        val critShareCount = finalGeneratedQuestions.count { it.kind == "concept" }
        Log.d("AI_TEST_DEBUG", "Final Test Selected (${finalGeneratedQuestions.size} questions): bySource=$bySource, byDifficulty=$byDiff, criticalConceptsShare=$critShareCount/${finalGeneratedQuestions.size}")

        val duration = aiTestDurationMinutes(finalGeneratedQuestions.size, config.difficulty)
        onStage("اكتمل تجهيز الاختبار بنجاح!", 100)

        var savedId: String? = null
        try {
            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val auth = getAuthHeader()
            if (settingsStore.isRealSession.first()) {
                val questionsJson = Json.encodeToJsonElement(kotlinx.serialization.builtins.ListSerializer(GeneratedQuestion.serializer()), finalGeneratedQuestions)
                val difficultyText = if (config.selectedDifficulties.isNotEmpty()) config.selectedDifficulties.joinToString(", ") else config.difficulty
                val utcStart = java.time.Instant.now().toString()
                Log.d("ACHIEVEMENT_DEBUG", "createAiTestSession started_at sent: $utcStart")
                val row = NewAiTestSession(
                    userId = userId.first(),
                    subjectId = _newSubjects.value.firstOrNull { it.name == subjectName }?.id ?: "",
                    unitIds = unitIds,
                    difficulty = difficultyText,
                    questionsJson = questionsJson,
                    durationMinutes = duration,
                    startedAt = utcStart
                )
                val response = RetrofitClient.apiService.createAiTestSession(
                    "$url/rest/v1/ai_generated_test_sessions", key, auth, session = row
                )
                val createdRows = response.body().orEmpty()
                savedId = if (response.isSuccessful) createdRows.firstOrNull()?.id else null
                Log.d(
                    "ACHIEVE_DEBUG",
                    "session_create response_code=${response.code()} rows=${createdRows.size} id=${savedId ?: "missing"}"
                )
                if (!response.isSuccessful) throw HttpException(response)
                if (!savedId.isNullOrBlank()) {
                    currentAiTestSessionId = savedId
                }
            }
        } catch (e: Exception) {
            Log.d("ACHIEVE_DEBUG", "session_create failed error=${e.javaClass.simpleName}")
            Log.w("AI_TEST_DEBUG", "Failed to save test session: ${e.message}")
        }

        val resolvedSessionId = savedId ?: java.util.UUID.randomUUID().toString()
        currentAiTestSessionId = resolvedSessionId
        AiTestSessionUi(
            sessionId = resolvedSessionId,
            subjectId = _newSubjects.value.firstOrNull { it.name == subjectName }?.id ?: "",
            unitIds = unitIds,
            difficulty = if (config.selectedDifficulties.isNotEmpty()) config.selectedDifficulties.joinToString(", ") else config.difficulty,
            durationMinutes = duration,
            questions = finalGeneratedQuestions,
            criticalCount = critShareCount,
            coverageCount = finalGeneratedQuestions.size,
            verifiedCount = finalGeneratedQuestions.size,
            verificationLevel = "independent",
            independentBatchesCount = 1,
            totalBatchesCount = 1,
            hadCriticalData = criticalTopicsNorm.isNotEmpty(),
            savedToServer = savedId != null,
            availabilityWarning = availabilityWarning
        )
    }

    private fun parseOptions(element: JsonElement?): List<String> {
        if (element == null || element is JsonNull) return emptyList()
        return try {
            when (element) {
                is JsonArray -> element.mapNotNull { el ->
                    when (el) {
                        is JsonPrimitive -> el.contentOrNull
                        is JsonObject -> el["text"]?.jsonPrimitive?.contentOrNull ?: el["content"]?.jsonPrimitive?.contentOrNull ?: el["option"]?.jsonPrimitive?.contentOrNull
                        else -> null
                    }
                }
                is JsonObject -> element.values.mapNotNull { it.jsonPrimitive.contentOrNull }
                is JsonPrimitive -> listOf(element.content)
                else -> emptyList()
            }
        } catch (e: Exception) {
            emptyList()
        }
    }

    private fun parseOptionsWithIds(element: JsonElement?): Pair<List<String>, Map<String, Int>> {
        if (element == null || element is JsonNull) return Pair(emptyList(), emptyMap())
        try {
            if (element is JsonArray) {
                val texts = mutableListOf<String>()
                val idMap = mutableMapOf<String, Int>()
                element.forEachIndexed { index, el ->
                    if (el is JsonObject) {
                        val id = el["id"]?.jsonPrimitive?.contentOrNull ?: el["key"]?.jsonPrimitive?.contentOrNull ?: index.toString()
                        val text = el["text"]?.jsonPrimitive?.contentOrNull ?: el["content"]?.jsonPrimitive?.contentOrNull ?: el["option"]?.jsonPrimitive?.contentOrNull ?: ""
                        texts.add(text)
                        idMap[id] = index
                    } else if (el is JsonPrimitive) {
                        val text = el.content
                        texts.add(text)
                        idMap[index.toString()] = index
                    }
                }
                return Pair(texts, idMap)
            }
        } catch (_: Exception) {}
        val simpleOpts = parseOptions(element)
        return Pair(simpleOpts, simpleOpts.indices.associate { it.toString() to it })
    }

    private fun mapDifficulty(diffStr: String?): Int {
        if (diffStr.isNullOrBlank()) return 2
        val d = diffStr.lowercase().trim()
        return when {
            d.contains("سهل") || d.contains("ميسر") || d.contains("easy") || d == "1" -> 1
            d.contains("متوسط") || d.contains("medium") || d == "2" -> 2
            d.contains("صعب") || d.contains("hard") || d == "3" -> 3
            d.contains("مهارات") || d.contains("عليا") || d.contains("ذكاء") || d.contains("تحدي") || d.contains("advanced") || d == "4" -> 4
            else -> 2
        }
    }

    private fun normalizeTextForDedup(text: String): String {
        return text.lowercase()
            .replace(Regex("[\\s\\$\\*\\\\\\p{Punct}]"), "")
    }

    private fun deduplicatePool(questions: List<PoolQuestion>): List<PoolQuestion> {
        val sourcePriority = mapOf("bank" to 1, "unit_quiz" to 2, "comprehensive" to 3)
        val sorted = questions.sortedBy { sourcePriority[it.source] ?: 99 }
        val seenMap = mutableMapOf<String, PoolQuestion>()
        val removedPerSource = mutableMapOf("bank" to 0, "unit_quiz" to 0, "comprehensive" to 0)

        for (q in sorted) {
            val normText = normalizeTextForDedup(q.text)
            val normOpts = q.options.map { normalizeTextForDedup(it) }.joinToString("|")
            val key = "$normText#$normOpts"
            if (seenMap.containsKey(key)) {
                removedPerSource[q.source] = (removedPerSource[q.source] ?: 0) + 1
            } else {
                seenMap[key] = q
            }
        }
        Log.d("AI_TEST_DEBUG", "Deduplication removed: bank=${removedPerSource["bank"]}, unit_quiz=${removedPerSource["unit_quiz"]}, comprehensive=${removedPerSource["comprehensive"]}, total unique=${seenMap.size}")
        return seenMap.values.toList()
    }

    private suspend fun loadQuestionPool(unitIds: List<String>): List<PoolQuestion> {
        if (unitIds.isEmpty()) return emptyList()
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        val unitIdsFilter = "in.(${unitIds.joinToString(",")})"

        return try {
            val banks = RetrofitClient.apiService.getNewQuestionBanks(
                "$url/rest/v1/NewQuestionBanks", key, auth,
                unitIdFilter = unitIdsFilter, isPublished = "eq.true", select = "id,unit_id,is_published"
            )
            val bankIds = banks.map { it.id }
            if (bankIds.isEmpty()) return emptyList()

            val items = RetrofitClient.apiService.getNewQuestionBankItems(
                "$url/rest/v1/NewQuestionBankItems", key, auth,
                bankIdFilter = "in.(${bankIds.joinToString(",")})", select = "id,bank_id,topic,difficulty,question,sub_parts,correct_index,solution,ai_guidance,svg_code"
            )
            val bankUnitMap = banks.associate { it.id to it.unit_id }
            var dropped = 0
            val parsed = items.mapNotNull { item ->
                val bId = item.bank_id ?: return@mapNotNull null
                val uId = bankUnitMap[bId] ?: return@mapNotNull null
                val corrIdx = item.correct_index ?: return@mapNotNull null
                val opts = parseOptions(item.sub_parts)
                if (item.question.isBlank() || opts.size != 4 || corrIdx !in 0..3) {
                    dropped++
                    return@mapNotNull null
                }
                PoolQuestion(
                    source = "bank",
                    sourceId = item.id,
                    unitId = uId,
                    topic = item.topic,
                    difficulty = item.difficulty?.coerceIn(1, 4) ?: 2,
                    text = item.question,
                    options = opts,
                    correctIndex = corrIdx,
                    explanation = item.solution ?: item.ai_guidance,
                    svgCode = item.svg_code
                )
            }
            Log.d("AI_TEST_DEBUG", "Source=bank (only) raw=${items.size}, after_cleaning=${parsed.size}, dropped=$dropped")
            parsed
        } catch (e: Exception) {
            if (e is kotlinx.coroutines.CancellationException) throw e
            Log.e("AI_TEST_DEBUG", "Source=bank fetch failed: ${e.message}")
            emptyList()
        }
    }


    private val selfCorrectionRegex = Regex("""عذراً|عذرا|لنصحح|دعنا|لنفترض|لنختر|لنعدل|لنجرب|لنعد الحساب|نعدل المعادلة|هذا ممتاز|مهلاً|مهلا""")

    private fun bracesBalanced(text: String): Boolean =
        text.count { it == '{' } == text.count { it == '}' }

    private suspend fun waitForIndependentVerifier(onWait: (Int) -> Unit): Boolean {
        val independent = (verifierModelsPass1 + verifierModelsPass2).distinct().filter { it != generatorModel && !deadModels.contains(it) }
        if (independent.isEmpty()) {
            Log.w("AITEST_DEBUG", "[gate] no independent model available")
            return false
        }
        val deadline = System.currentTimeMillis() + 45_000L
        var ok = independent.any { !inCooldown(it) && !deadModels.contains(it) }
        val startTime = System.currentTimeMillis()
        while (!ok && System.currentTimeMillis() < deadline) {
            val remaining = ((deadline - System.currentTimeMillis()) / 1000).toInt().coerceAtLeast(0)
            onWait(remaining)
            kotlinx.coroutines.delay(2000L)
            ok = independent.any { !inCooldown(it) && !deadModels.contains(it) }
        }
        val elapsed = ((System.currentTimeMillis() - startTime) / 1000).toInt()
        val blocked = independent.filter { inCooldown(it) || deadModels.contains(it) }
        Log.d("AITEST_DEBUG", "[gate] waited=${elapsed}s available=$ok blocked=$blocked")
        return ok
    }
    private val verifierModelsPass1 = listOf("gemini-3.8-flash", "gemini-3.1-pro-preview")
    private val verifierModelsPass2 = listOf("gemini-3.1-pro-preview", "gemini-3.8-flash")
    private val verifierFallbackModel = "gemini-3.5-flash-lite"

    private fun timeoutFor(model: String): Long = if (model.contains("pro", ignoreCase = true)) 45_000L else 30_000L

    private fun buildVerifierPrompt(questions: List<GeneratedQuestion>, subject: String, grade: String): String {
        val letters = listOf("A", "B", "C", "D")
        val body = questions.mapIndexed { i, q ->
            "<<<S${i + 1}>>>\nالسؤال: ${q.stem}\n" +
                q.choices.mapIndexed { ci, c -> "${letters[ci]}: $c" }.joinToString("\n") + "\n<<<ENDS>>>"
        }.joinToString("\n\n")
        return """
أنت محكّم رياضيات/علوم صارم لمادة $subject للصف $grade وفق المنهاج السوري.
أمامك أسئلة اختيار من متعدد. مهمتك: حلّ كل سؤال بنفسك بدقة وبخطوات كاملة داخلية، ثم اختيار الخيار الصحيح بيقين.
لا تخمّن ولا تفترض أن خياراً بعينه صحيح. إن كان أكثر من خيار صحيحاً، أو لا يوجد خيار صحيح، أو كان السؤال ناقصاً أو غامضاً أو غير قابل للحل بالمعطيات، فاكتب الحرف X.

الأسئلة:
$body

الصيغة المطلوبة حرفياً: سطر واحد لكل سؤال، بلا شرح ولا أي نص آخر:
S1: حرف
S2: حرف
... وهكذا حتى آخر سؤال. الحرف واحد فقط من A أو B أو C أو D أو X.
        """.trimIndent()
    }

    private fun buildOptionCheckPrompt(questions: List<GeneratedQuestion>, subject: String, grade: String): String {
        val letters = listOf("A", "B", "C", "D")
        val body = questions.mapIndexed { i, q ->
            "<<<S${i + 1}>>>\nالسؤال: ${q.stem}\n" +
                q.choices.mapIndexed { ci, c -> "${letters[ci]}: $c" }.joinToString("\n") + "\n<<<ENDS>>>"
        }.joinToString("\n\n")
        return """
أنت محكّم صارم لمادة $subject للصف $grade وفق المنهاج السوري. لكل سؤال: عوّض كل خيار على حدة في معطيات السؤال أو اختبر صحته منفرداً، وتحقق عددياً من أي ادعاء يرد في نص السؤال. أبقِ الخيار الذي يتحقق بيقين. إن تحقق أكثر من خيار، أو لم يتحقق أي منها، أو وُجد تناقض في المعطيات أو نقص فيها، فاكتب X. لا تثق بأي خيار لمجرد أنه يبدو معقولاً. أعد سطراً لكل سؤال بالصيغة: S1: حرف (A أو B أو C أو D أو X).

الأسئلة:
$body

الصيغة المطلوبة حرفياً: سطر واحد لكل سؤال، بلا شرح ولا أي نص آخر:
S1: حرف
S2: حرف
... وهكذا حتى آخر سؤال. الحرف واحد فقط من A أو B أو C أو D أو X.
        """.trimIndent()
    }

    private fun parseVerifierOutput(raw: String, count: Int): Map<Int, String> {
        val out = mutableMapOf<Int, String>()
        Regex("""S(\d+)\s*[:：]\s*([ABCDX])""", RegexOption.IGNORE_CASE).findAll(raw).forEach { m ->
            val idx = m.groupValues[1].toIntOrNull() ?: return@forEach
            if (idx in 1..count) out[idx - 1] = m.groupValues[2].uppercase()
        }
        return out
    }

    private data class VerificationResult(
        val survivors: List<GeneratedQuestion>,
        val failedBatches: Int,
        val verificationLevel: String,
        val independentBatchesCount: Int,
        val totalBatchesCount: Int
    )

    private suspend fun verifyGeneratedQuestions(candidates: List<GeneratedQuestion>, subject: String, grade: String): VerificationResult {
        if (candidates.isEmpty()) return VerificationResult(emptyList(), 0, "independent", 0, 0)
        val letters = listOf("A", "B", "C", "D")
        val chunks = candidates.chunked(10)
        val survivors = mutableListOf<GeneratedQuestion>()
        var failedBatches = 0
        var totalWeakVetoIgnored = 0
        var independentBatchesCount = 0
        var retriedCount = 0
        var fallbackCount = 0
        val totalBatches = chunks.size
        val gate = Semaphore(4)

        Log.d("AITEST_DEBUG", "[verify] models pass1=$verifierModelsPass1 pass2=$verifierModelsPass2")

        val result = kotlinx.coroutines.withTimeoutOrNull(75_000L) {
            kotlinx.coroutines.coroutineScope {
                chunks.map { chunk ->
                    async {
                        gate.withPermit {
                            val prompt1 = buildVerifierPrompt(chunk, subject, grade)
                            val prompt2 = buildOptionCheckPrompt(chunk, subject, grade)

                            var res1 = callGeminiOrNull(prompt1, "أعطني الأحرف للتمريرة الأولى.", null, emptyList(), models = verifierModelsPass1, perCallTimeoutMs = timeoutFor(verifierModelsPass1.first()))
                            var retried1 = false
                            if (res1 == null) {
                                Log.w("AITEST_DEBUG", "[verify] batch retry pass=1 after none")
                                kotlinx.coroutines.delay(8000L)
                                res1 = callGeminiOrNull(prompt1, "أعطني الأحرف للتمريرة الأولى (إعادة).", null, emptyList(), models = verifierModelsPass1, perCallTimeoutMs = timeoutFor(verifierModelsPass1.first()))
                                synchronized(this@MainViewModel) { retriedCount++ }
                                retried1 = true
                            }

                            val throttleHint = inCooldown("gemini-3.8-flash") || inCooldown("gemini-3.1-pro-preview")
                            if (throttleHint) kotlinx.coroutines.delay(4000L)

                            var res2 = callGeminiOrNull(prompt2, "أعطني الأحرف للتمريرة الثانية.", null, emptyList(), models = verifierModelsPass2, perCallTimeoutMs = timeoutFor(verifierModelsPass2.first()))
                            var retried2 = false
                            if (res2 == null) {
                                Log.w("AITEST_DEBUG", "[verify] batch retry pass=2 after none")
                                kotlinx.coroutines.delay(8000L)
                                res2 = callGeminiOrNull(prompt2, "أعطني الأحرف للتمريرة الثانية (إعادة).", null, emptyList(), models = verifierModelsPass2, perCallTimeoutMs = timeoutFor(verifierModelsPass2.first()))
                                synchronized(this@MainViewModel) { retriedCount++ }
                                retried2 = true
                            }

                            val text1 = res1?.first
                            val model1 = res1?.second ?: "none"
                            val verdicts1 = if (text1 != null) parseVerifierOutput(text1, chunk.size) else emptyMap()

                            val text2 = res2?.first
                            val model2 = res2?.second ?: "none"
                            val verdicts2 = if (text2 != null) parseVerifierOutput(text2, chunk.size) else emptyMap()

                            val indep1 = res1 != null && model1 != generatorModel
                            val indep2 = res2 != null && model2 != generatorModel

                            val batchHasIndep = indep1 || indep2
                            if (batchHasIndep) {
                                synchronized(this@MainViewModel) { independentBatchesCount++ }
                            }

                            if (verdicts1.isEmpty() && verdicts2.isEmpty()) {
                                Log.w("AITEST_DEBUG", "[verify] batch result pass1=none pass2=none retry=${retried1 || retried2} fallback=true")
                                Log.w("AITEST_DEBUG", "[verify] batch failed both passes, trying fallback=$verifierFallbackModel")
                                val resFallback = callGeminiOrNull(prompt1, "احتياط التحقق.", null, emptyList(), models = listOf(verifierFallbackModel), perCallTimeoutMs = 30_000L)
                                val textF = resFallback?.first
                                val verdictsF = if (textF != null) parseVerifierOutput(textF, chunk.size) else emptyMap()
                                synchronized(this@MainViewModel) { fallbackCount++ }

                                if (verdictsF.isEmpty()) {
                                    synchronized(this@MainViewModel) { failedBatches++ }
                                    emptyList<GeneratedQuestion>()
                                } else {
                                    chunk.filterIndexed { i, q ->
                                        val declared = letters[q.correctIndex]
                                        verdictsF[i] == declared
                                    }
                                }
                            } else {
                                Log.d("AITEST_DEBUG", "[verify] batch result pass1=$model1 pass2=$model2 retry=${retried1 || retried2} fallback=false")
                                var pass1Agree = 0
                                var pass2Agree = 0
                                var bothAgree = 0
                                var droppedCount = 0
                                var batchWeakVetoIgnored = 0

                                val hasIndepPass = indep1 || indep2

                                val filtered = chunk.filterIndexed { i, q ->
                                    val declared = letters[q.correctIndex]
                                    val s1 = verdicts1[i]
                                    val s2 = verdicts2[i]

                                    if (verdicts1.isNotEmpty() && s1 == declared) pass1Agree++
                                    if (verdicts2.isNotEmpty() && s2 == declared) pass2Agree++

                                    if (s1 == "X" || s2 == "X") {
                                        droppedCount++
                                        return@filterIndexed false
                                    }

                                    val keep: Boolean
                                    if (hasIndepPass) {
                                        val p1IndepOk = !indep1 || s1 == declared
                                        val p2IndepOk = !indep2 || s2 == declared
                                        keep = p1IndepOk && p2IndepOk

                                        if (keep) {
                                            if ((!indep1 && s1 != null && s1 != declared) || (!indep2 && s2 != null && s2 != declared)) {
                                                batchWeakVetoIgnored++
                                            }
                                        }
                                    } else {
                                        val p1Ok = verdicts1.isEmpty() || s1 == declared
                                        val p2Ok = verdicts2.isEmpty() || s2 == declared
                                        keep = p1Ok && p2Ok
                                    }

                                    if (keep) {
                                        bothAgree++
                                    } else {
                                        droppedCount++
                                    }
                                    keep
                                }

                                synchronized(this@MainViewModel) {
                                    totalWeakVetoIgnored += batchWeakVetoIgnored
                                }
                                filtered
                            }
                        }
                    }
                }.awaitAll().forEach { survivors.addAll(it) }
            }
        }

        val verificationLevel = if (independentBatchesCount >= totalBatches && totalBatches > 0) "independent" else "weak"
        Log.d("AITEST_DEBUG", "[verify] level=$verificationLevel independentBatches=$independentBatchesCount/$totalBatches retriedBatches=$retriedCount fallbackBatches=$fallbackCount")
        return VerificationResult(survivors, failedBatches, verificationLevel, independentBatchesCount, totalBatches)
    }

    // Helper types + functions referenced by generateAiTest
    private data class AiTestTarget(val conceptText: String, val unitId: String?, val unitName: String?, val source: String)

    private suspend fun sectionIdsForConcept(concept: String): List<String> = try {
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        RetrofitClient.apiService.getSectionIdsByConcept("$url/rest/v1/NewLessonSectionExercises", key, getAuthHeader(),
            conceptFilter = "eq.$concept").mapNotNull { it.sectionId }.distinct()
    } catch (e: Exception) { Log.w("AITEST_DEBUG", "sectionIdsForConcept failed: ${e.message}"); emptyList() }

    private suspend fun fetchExerciseSamplesForGrounding(sectionIds: Collection<String>): String {
        if (sectionIds.isEmpty()) return ""
        return try {
            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val auth = getAuthHeader()
            val samples = RetrofitClient.apiService.getExerciseSamplesBySections(
                "$url/rest/v1/NewLessonSectionExercises", key, auth,
                sectionIdFilter = "in.(${sectionIds.joinToString(",")})"
            )
            if (samples.isEmpty()) return ""
            val picked = samples.shuffled().sortedByDescending { !it.strategyText.isNullOrBlank() }.take(6)
            val text = "[أمثلة تمارين المنهج لهذه المفاهيم، للاستلهام بالأنماط والحالات فقط وليس للنسخ]:\n" +
                picked.joinToString("\n") { 
                    "- (حالة: ${it.primaryConcept ?: "عام"}): ${it.questionText.replace(svgStripRegex, "").trim().take(400)}" +
                    (if (!it.strategyText.isNullOrBlank()) " | استراتيجية: ${it.strategyText.trim().take(300)}" else "")
                }
            Log.d("AITEST_DEBUG", "[ground] exercise samples chars=${text.length}")
            text
        } catch (e: Exception) {
            Log.w("AITEST_DEBUG", "Exercise samples fetch failed: ${e.message}")
            ""
        }
    }

    private fun arabicStems(text: String): Set<String> =
        text.replace(Regex("[^\\p{L}\\s]"), " ").split(Regex("\\s+"))
            .map { it.removePrefix("ال").removePrefix("لل") }
            .filter { it.length >= 4 }.map { it.take(5) }.toSet()

    private val svgStripRegex = Regex("<svg[\\s\\S]*?</svg>", RegexOption.IGNORE_CASE)

    private fun parseGeneratedQuestions(
        raw: String, targets: Map<String, AiTestTarget>, maxCount: Int
    ): Pair<List<GeneratedQuestion>, List<String>> {
        val drops = mutableListOf<String>()
        val out = mutableListOf<GeneratedQuestion>()
        val labelRegex = Regex("""^\s*(TARGET|KIND|STEM|A|B|C|D|CORRECT|EXPLANATION)\s*[:：]\s*(.*)$""")
        val badChoiceRegex = Regex("""(جميع|كل)\s*(ما\s*سبق|الإجابات|الخيارات)|لا\s*شيء\s*مما\s*سبق|(الخيار|الإجابة)\s*[أبجدABCD]\b""")
        val letters = listOf("A", "B", "C", "D")

        for (m in Regex("""<<<Q>>>([\s\S]*?)<<<END>>>""").findAll(raw)) {
            if (out.size >= maxCount) break
            val fields = mutableMapOf<String, StringBuilder>()
            var current: String? = null
            for (line in m.groupValues[1].lines()) {
                val lm = labelRegex.matchEntire(line)
                if (lm != null) {
                    current = lm.groupValues[1]
                    fields[current] = StringBuilder(lm.groupValues[2].trim())
                } else if (current != null) {
                    fields[current]!!.append("\n").append(line)
                }
            }
            fun f(k: String) = fields[k]?.toString()?.trim().orEmpty()

            val tag = f("TARGET").replace(Regex("[^A-Za-z0-9]"), "").uppercase()
            val target = targets[tag]
            if (target == null) { drops.add("unknown target '$tag'"); continue }
            val stem = f("STEM")
            if (stem.length < 15 || stem.contains("[[") || stem.contains("###")) { drops.add("bad stem ($tag)"); continue }
            val choices = letters.map { f(it) }
            if (choices.any { it.isBlank() }) { drops.add("missing choice ($tag)"); continue }
            if (choices.map { it.replace(Regex("\\s+"), "") }.distinct().size < 4) { drops.add("duplicate choices ($tag)"); continue }
            if (choices.any { badChoiceRegex.containsMatchIn(it) }) { drops.add("relative choice ($tag)"); continue }
            val correctIdx = letters.indexOf(f("CORRECT").trim().uppercase().take(1))
            if (correctIdx < 0) { drops.add("bad CORRECT ($tag)"); continue }
            val explanation = f("EXPLANATION")
            if (explanation.isBlank()) { drops.add("no explanation ($tag)"); continue }
            val kind = f("KIND").lowercase().let { if (it in setOf("concept", "common_mistake", "exam_style", "statement_choice", "trap", "synthesis", "reverse", "error_detection")) it else "concept" }

            if (selfCorrectionRegex.containsMatchIn(explanation) || selfCorrectionRegex.containsMatchIn(stem)) { drops.add("self-correction ($tag)"); continue }
            val maxExplanation = if (kind in setOf("statement_choice", "error_detection", "synthesis")) 1300 else 800
            if (explanation.length > maxExplanation) { drops.add("long explanation ($tag)"); continue }
            if (!bracesBalanced(stem) || choices.any { !bracesBalanced(it) } || !bracesBalanced(explanation)) { drops.add("unbalanced braces ($tag)"); continue }

            // خلط الخيارات برمجياً (النماذج تميل لوضع الصحيح أولاً)
            val shuffled = choices.mapIndexed { i, t -> t to (i == correctIdx) }.shuffled()
            out.add(GeneratedQuestion(
                id = java.util.UUID.randomUUID().toString(), source = target.source,
                conceptText = target.conceptText, unitId = target.unitId, unitName = target.unitName,
                kind = kind, stem = stem, choices = shuffled.map { it.first },
                correctIndex = shuffled.indexOfFirst { it.second }, explanation = explanation
            ))
        }
        return out to drops
    }

    private suspend fun runAiTestBatch(label: String, prompt: String, targets: Map<String, AiTestTarget>, requested: Int): List<GeneratedQuestion> {
        var best: List<GeneratedQuestion> = emptyList()
        for (attempt in 1..2) {
            val rawPair = try {
                callGeminiWithModel(prompt, "ولّد الأسئلة الآن بالصيغة المطلوبة حرفياً.", null, emptyList())
            } catch (e: Throwable) {
                if (e is kotlinx.coroutines.CancellationException) throw e
                Log.w("AITEST_DEBUG", "[$label] attempt $attempt: gemini failed - ${e.message}")
                null
            }
            val raw = rawPair?.first
            if (raw == null) { continue }
            val (valid, drops) = parseGeneratedQuestions(raw, targets, requested)
            Log.d("AITEST_DEBUG", "[$label] attempt=$attempt rawLen=${raw.length} valid=${valid.size}/$requested drops=$drops")
            if (valid.size > best.size) best = valid
            if (best.size >= kotlin.math.ceil(requested * 0.5).toInt()) break
        }
        return best
    }

    private suspend fun fetchPastPaperStyleText(subjectId: String, scopeUnits: List<NewUnit>, concepts: List<CriticalConcept>): String {
        return try {
            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val auth = getAuthHeader()
            val paperIds = RetrofitClient.apiService.getPastPaperIdsForSubject("${url}/rest/v1/NewPastPapers", key, auth, subjectIdFilter = "eq.$subjectId").map { it.id }
            if (paperIds.isEmpty()) return ""
            val samples = RetrofitClient.apiService.getPastPaperStyleSamples("${url}/rest/v1/NewPastPaperQuestions", key, auth, paperIdFilter = "in.(${paperIds.joinToString(",")})")
            if (samples.isEmpty()) return ""
            val focus = (scopeUnits.map { it.name } + concepts.map { it.conceptText }).flatMap { arabicStems(it) }.toSet()
            val picked = samples.shuffled().sortedByDescending { s -> arabicStems((s.topic ?: "") + " " + s.question.take(200)).count { it in focus } }.take(5)
            "[عينات من أسئلة الدورات الامتحانية السابقة. للاستلهام بنمط الصياغة والصعوبة فقط، يُمنع نسخها أو تغيير أرقامها فقط]:\n" +
                picked.joinToString("\n") { "- (${it.topic ?: "عام"}): ${it.question.replace(svgStripRegex, "").trim().take(350)}" }
        } catch (e: Exception) {
            Log.w("AITEST_DEBUG", "Past paper style fetch failed: ${e.message}")
            ""
        }
    }

    private fun buildAiTestBatchPrompt(
        subject: String, grade: String, difficulty: String, batchLabel: String, questionCount: Int,
        targetsText: String, contextText: String, styleText: String, misconceptionText: String, kindGuidance: String
    ): String {
        val difficultyGuide = when (difficulty) {
            "سهل" -> "تطبيق مباشر لتعريف أو قانون في خطوة واحدة بأعداد بسيطة."
            "متوسط" -> "خطوتان إلى ثلاث خطوات: تطبيق قانون مع حساب أو تبرير بسيط."
            "صعب" -> "دمج مفهومين أو فخ شائع يحتاج انتباهاً، بنمط أسئلة الدورات الوزارية."
            else -> "مهارات عليا: تحليل واستنتاج وربط غير مباشر يتطلب تفكيراً وليس تطبيقاً آلياً."
        }
        return """
أنت خبير بناء اختبارات موضوعية (اختيار من متعدد) لمادة $subject للصف $grade وفق المنهاج السوري المعتمد.
مهمتك: توليد $questionCount سؤالاً جديداً ضمن "$batchLabel" بالصيغة المنظمة الموضحة في النهاية حرفياً، دون أي نص خارجها.

[مستوى الصعوبة المطلوب: $difficulty] $difficultyGuide

[الأهداف المطلوب توليد أسئلة عنها، لكل هدف رمز]:
$targetsText

[المحتوى المرجعي من المنهاج: مصدرك الحصري للمصطلحات وطرائق الحل]:
$contextText

$styleText
$misconceptionText

قواعد إلزامية صارمة:
1) التأريض: استخدم حصراً المفاهيم والمصطلحات وطرائق الحل الواردة في المحتوى المرجعي. لا تخترع قوانين أو مصطلحات أو طرقاً من خارج المنهاج السوري.
2) الصحة أولاً: حلّ كل سؤال بنفسك بدقة قبل كتابة الإجابة الصحيحة. الخيار الصحيح واحد فقط وصحيح بيقين. إن لم تكن متأكداً تماماً من صحة سؤال فلا تكتبه وابنِ بدلاً منه سؤالاً أبسط تتأكد منه.
3) الأصالة: ممنوع نسخ أي سؤال من العينات أو المحتوى حرفياً، أو تغيير أرقامها فقط. ابنِ سؤالاً جديداً يختبر نفس الفكرة بصياغة وأرقام وسياق مختلفة.
4) المشتتات: الخيارات الخاطئة الثلاثة تمثل أخطاء شائعة حقيقية (خطأ إشارة، تعويض خاطئ، نسيان شرط، خلط قانونين...) وليست عشوائية.
5) ممنوع خيارات من نوع (جميع ما سبق) أو (لا شيء مما سبق) أو (أ و ب معاً) أو أي خيار يشير لخيار آخر، لأن ترتيب الخيارات سيُخلَط لاحقاً.
6) لا تكتب أسئلة تحتاج رسماً أو شكلاً هندسياً أو جدولاً. نص فقط.
7) كل رمز أو معادلة رياضية بين \( ... \) (أو \[ ... \] للمعادلات المنفصلة). ممنوع استخدام علامة الدولار، وممنوع Markdown، وممنوع أي وسوم مثل [عنوان] أو ###.
8) أنواع الأسئلة KIND: concept = مفهوم أو تطبيق مباشر. common_mistake = خياراته الخاطئة مبنية على خطأ شائع محدد. exam_style = بروح أسئلة الدورات الامتحانية. statement_choice = السؤال يعرض المعطيات المشتركة ثم يسأل "أي العبارات الآتية صحيحة؟"، وكل خيار عبارة مكتفية بذاتها تذكر معطياتها كاملة وتتناول مفهوماً مختلفاً، وعبارة واحدة فقط صحيحة والباقي خاطئ بخطأ دقيق معقول. وفي شرح هذا النوع اذكر سبب خطأ كل عبارة خاطئة باختصار (يُسمح حتى 6 جمل). وفي سطر الصيغة المطلوبة اجعل KIND: concept أو common_mistake أو exam_style أو statement_choice. $kindGuidance
9) لكل سؤال شرح مختصر (2 إلى 4 جمل) يوضح سبب صحة الخيار الصحيح وسبب خطأ أبرز مشتت.
10) وزّع موضع الإجابة الصحيحة بين A وB وC وD بشكل متنوع.
11) اتساق المعطيات: كل معطى عددي يجب أن ينسجم مع بقية المعطيات ومع الجواب. ممنوع ذكر نتيجة قابلة للحساب كأنها فرض (مثل "علماً أن المستوي مماس للكرة" أو "إذا علمت أن المستقيمين متعامدان") مع إعطاء أعداد لا تحققها. إما أعطِ المعطيات العددية واطلب النتيجة، أو اذكر الفرض دون أعداد زائدة. تحقق بالحساب قبل الكتابة أن الأعداد المعطاة تحقق كل فرض مذكور.
12) كتابة الرياضيات: كل رمز أو معادلة أو متغير، حتى أبسطها (مثل x^2+2x أو u_n=3n+1)، يُكتب بصيغة LaTeX بين \( \). ممنوع منعاً باتاً كتابة الرموز أو العمليات بالكلمات (مثل "اكس مربع زائد اثنان"). ممنوع علامة الدولار. الأرقام العادية داخل جملة نصية تبقى كما هي.
13) الشرح لا يغيّر معطيات السؤال ولا يضيف معطيات جديدة ولا يصحح السؤال. إن احتجت تعديل معطى لتبرير الجواب فالسؤال معيب، فاكتب سؤالاً آخر.

الصيغة المطلوبة حرفياً لكل سؤال (كرر الكتلة لكل سؤال، بلا أي نص قبلها أو بعدها أو بينها):
<<<Q>>>
TARGET: رمز الهدف (مثل C1 أو V3)
KIND: concept أو common_mistake أو exam_style أو statement_choice
STEM: نص السؤال (قد يمتد لعدة أسطر)
A: الخيار الأول
B: الخيار الثاني
C: الخيار الثالث
D: الخيار الرابع
CORRECT: حرف واحد من A أو B أو C أو D
EXPLANATION: الشرح
<<<END>>>

ابدأ الآن مباشرة بأول كتلة <<<Q>>>.
    """.trimIndent()
    }

    // callGemini wrapper changes: callGeminiOrNull + thin wrapper
    private val geminiGenModels = listOf("gemini-3.5-flash-lite", "gemini-3.8-flash")
    private val geminiCandidateModels = listOf("gemini-3.5-flash-lite", "gemini-3.8-flash")
    private val generatorModel = "gemini-3.5-flash-lite"
    private val modelCooldownUntil = java.util.concurrent.ConcurrentHashMap<String, Long>()
    private val deadModels = java.util.concurrent.ConcurrentHashMap.newKeySet<String>()
    private fun inCooldown(m: String) = (modelCooldownUntil[m] ?: 0L) > System.currentTimeMillis()

    private val _availableGenModels = MutableStateFlow<List<String>>(emptyList())
    val availableGenModels: StateFlow<List<String>> = _availableGenModels.asStateFlow()
    private val _isPrechecked = MutableStateFlow(false)
    val isPrechecked: StateFlow<Boolean> = _isPrechecked.asStateFlow()

    fun precheckGenModels() {
        viewModelScope.launch(Dispatchers.IO) {
            val working = mutableListOf<String>()
            for (m in geminiGenModels) {
                val res = callGeminiOrNull("أنت مساعد.", "Hi", null, emptyList(), models = listOf(m), perCallTimeoutMs = 10_000L)
                if (res != null) working.add(m)
            }
            _availableGenModels.value = working
            _isPrechecked.value = true
        }
    }

    private suspend fun <T> aiCall(block: suspend () -> T): T {
        val apiKey = geminiApiKey.first().replace("\"", "").replace("'", "").trim()
        if (apiKey.isBlank()) {
            throw AppError.Ai.ApiKeyMissing
        }

        val isConnected = com.example.utils.NetworkMonitor.isOnline.value

        return try {
            kotlinx.coroutines.withTimeout(35_000L) {
                block()
            }
        } catch (e: kotlinx.coroutines.TimeoutCancellationException) {
            throw AppError.Ai.AiTimeout
        } catch (e: AppError) {
            throw e
        } catch (e: Throwable) {
            if (e is kotlinx.coroutines.CancellationException) throw e

            val msg = e.message.orEmpty()
            val isNetworkErr = e is java.net.UnknownHostException ||
                               e is java.net.ConnectException ||
                               e is java.net.SocketTimeoutException ||
                               e is java.net.SocketException ||
                               e is javax.net.ssl.SSLException ||
                               e is javax.net.ssl.SSLHandshakeException ||
                               e is java.io.IOException ||
                               msg.contains("Connection reset", ignoreCase = true)

            val isLocationErr = msg.contains("User location is not supported", ignoreCase = true) ||
                                msg.contains("FAILED_PRECONDITION", ignoreCase = true)

            val mapped = ErrorMapper.toAppError(e)

            when {
                isLocationErr -> throw AppError.Ai.Unreachable
                isNetworkErr -> {
                    if (isConnected) {
                        throw AppError.Ai.Unreachable
                    } else {
                        throw AppError.Offline
                    }
                }
                mapped is AppError.Ai.QuotaExceeded || mapped is AppError.Ai.ModelOverloaded || mapped is AppError.Ai.ApiKeyInvalid -> throw mapped
                else -> throw mapped
            }
        }
    }

    private suspend fun callGeminiOrNull(
        systemPrompt: String,
        userVisibleText: String?,
        imageBitmap: android.graphics.Bitmap?,
        chatHistory: List<ChatMessage>,
        models: List<String> = geminiCandidateModels,
        perCallTimeoutMs: Long = 35_000L
    ): Pair<String, String>? {
        return try {
            callGeminiWithModel(systemPrompt, userVisibleText, imageBitmap, chatHistory, models, perCallTimeoutMs)
        } catch (e: Throwable) {
            if (e is kotlinx.coroutines.CancellationException) throw e
            Log.w("AITEST_DEBUG", "callGeminiOrNull failed: ${e.message}")
            null
        }
    }

    private suspend fun callGeminiWithModel(
        systemPrompt: String,
        userVisibleText: String?,
        imageBitmap: android.graphics.Bitmap?,
        chatHistory: List<ChatMessage>,
        models: List<String> = geminiCandidateModels,
        perCallTimeoutMs: Long = 35_000L
    ): Pair<String, String> {
        return aiCall {
            val apiKey = geminiApiKey.first().replace("\"", "").replace("'", "").trim()
            if (apiKey.isBlank()) throw AppError.Ai.ApiKeyMissing

            val contents = mutableListOf<GeminiContent>()
            chatHistory.forEach { msg ->
                contents.add(GeminiContent(role = if (msg.isFromUser) "user" else "model", parts = listOf(GeminiPart(text = msg.text))))
            }

            val parts = mutableListOf<GeminiPart>()
            if (!userVisibleText.isNullOrBlank()) parts.add(GeminiPart(text = userVisibleText))
            if (imageBitmap != null) {
                val bos = ByteArrayOutputStream()
                imageBitmap.compress(Bitmap.CompressFormat.JPEG, 80, bos)
                val base64Image = Base64.encodeToString(bos.toByteArray(), Base64.NO_WRAP)
                parts.add(GeminiPart(inlineData = GeminiInlineData(mimeType = "image/jpeg", data = base64Image)))
            }
            if (parts.isEmpty()) parts.add(GeminiPart(text = "ابدأ التوجيه الآن."))
            contents.add(GeminiContent(role = "user", parts = parts))

            val sysInst = GeminiContent(role = "user", parts = listOf(GeminiPart(text = systemPrompt)))
            val request = GeminiRequest(contents = contents, systemInstruction = sysInst)

            val modelsToTry = models.filter { model ->
                !deadModels.contains(model) && !inCooldown(model)
            }.ifEmpty { models.filter { !deadModels.contains(it) } }

            var lastError: AppError = AppError.Ai.ModelOverloaded

            for (modelName in modelsToTry) {
                if (deadModels.contains(modelName) || inCooldown(modelName)) continue

                for (attempt in 1..2) {
                    try {
                        val url = "https://generativelanguage.googleapis.com/v1beta/models/$modelName:generateContent?key=$apiKey"
                        val response = RetrofitClient.geminiApiService.generateGeminiContent(url, request)
                        val text = response.candidates?.firstOrNull()?.content?.parts?.firstOrNull()?.text
                        if (!text.isNullOrBlank()) {
                            Log.d("AITEST_DEBUG", "gemini succeeded model=$modelName")
                            return@aiCall Pair(text, modelName)
                        } else {
                            lastError = AppError.Ai.EmptyResponse
                        }
                    } catch (e: retrofit2.HttpException) {
                        val code = e.code()
                        val body = try { e.response()?.errorBody()?.string().orEmpty() } catch (_: Exception) { "" }
                        Log.w("AITEST_DEBUG", "gemini model=$modelName failed HTTP $code")
                        val errText = body.lowercase()

                        if (errText.contains("user location is not supported") || errText.contains("failed_precondition")) {
                            throw AppError.Ai.Unreachable
                        } else if (code == 429 || errText.contains("resource_exhausted")) {
                            lastError = AppError.Ai.QuotaExceeded
                            break
                        } else if (code == 503 || errText.contains("unavailable")) {
                            if (attempt == 1) {
                                kotlinx.coroutines.delay(2000L)
                                continue
                            }
                            lastError = AppError.Ai.ModelOverloaded
                            break
                        } else if (code == 401 || code == 403 || errText.contains("api_key_invalid")) {
                            throw AppError.Ai.ApiKeyInvalid
                        } else {
                            break
                        }
                    } catch (e: Throwable) {
                        if (e is kotlinx.coroutines.CancellationException) throw e
                        val mapped = ErrorMapper.toAppError(e)
                        lastError = mapped
                        break
                    }
                }
            }
            throw lastError
        }
    }

    private suspend fun callGeminiForChat(systemPrompt: String, userVisibleText: String?, imageBitmap: android.graphics.Bitmap?, chatHistory: List<ChatMessage>): String {
        val key = geminiApiKey.first().replace("\"", "").replace("'", "").trim()
        if (key.isBlank()) throw AppError.Ai.ApiKeyMissing
        val pair = callGeminiWithModel(systemPrompt, userVisibleText, imageBitmap, chatHistory)
        val text = pair.first
        if (text.isBlank()) throw AppError.Ai.EmptyResponse
        return sanitizeLatex(text)
    }

    init {
        tts = TextToSpeech(application, this)

        viewModelScope.launch(Dispatchers.IO) {
            try {
                settingsStore.clearLegacyPassword()
                restoreSessionFromRefreshToken()
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.e("AUTH_RESTORE", "Session initialization failed: ${e.javaClass.simpleName}")
                try {
                    settingsStore.clearAuthSession()
                } catch (clearError: Exception) {
                    Log.e("AUTH_RESTORE", "Unable to clear invalid session: ${clearError.javaClass.simpleName}")
                }
                _authMessage.value = "انتهت الجلسة، يرجى تسجيل الدخول مجدداً."
            } finally {
                sessionRestoreComplete.value = true
            }
            viewModelScope.launch(Dispatchers.IO) {
                uploadPendingCrashReport()
            }
            loadCurriculumCacheFromDisk()
            loadCurriculumOptions()
            syncPendingOps()
            loadForumPosts()
        }

        com.example.utils.NetworkMonitor.onNetworkAvailable = {
            if (sessionRestoreComplete.value) syncPendingOps(1500L)
        }

        // مراقب الجلسة لتحديث البيانات عند تسجيل الدخول أو الخروج
        combine(
            userId.distinctUntilChanged(),
            supabaseToken.distinctUntilChanged(),
            isRealSession.distinctUntilChanged(),
            sessionRestoreComplete
        ) { id, token, real, restored ->
            restored && id.isNotBlank() && token.isNotBlank()
        }.onEach { isValid ->
            if (isValid) {
                _isSessionExpired.value = false
                loadCurriculumOptions()
                syncPendingOps()
            }
        }.launchIn(viewModelScope)
    }

    private suspend fun restoreSessionFromRefreshToken() {
        try {
            val storedUserId = settingsStore.supabaseUserId.first()
            if (storedUserId.isBlank()) return
            if (!settingsStore.isRealSession.first()) {
                settingsStore.clearAuthSession()
                return
            }

            val refreshToken = settingsStore.refreshToken.first()
            if (refreshToken.isBlank()) throw IllegalStateException("Refresh token is unavailable")
            val response = RetrofitClient.refreshSession(refreshToken)
            val accessToken = response.access_token
            if (accessToken.isNullOrBlank()) throw IllegalStateException("Refresh response has no access token")
            settingsStore.saveTokens(
                accessToken = accessToken,
                refreshTokenStr = response.refresh_token ?: refreshToken,
                expiresInSeconds = response.expires_in ?: 3600L
            )
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (_: Exception) {
            try {
                settingsStore.clearAuthSession()
            } catch (_: Exception) {
            }
            _authMessage.value = "انتهت الجلسة، يرجى تسجيل الدخول مجدداً."
        }
    }

    private suspend fun uploadPendingCrashReport() {
        val reportFile = java.io.File(getApplication<Application>().filesDir, "crash_report.txt")
        try {
            if (!reportFile.isFile) return
            val report = reportFile.readText(Charsets.UTF_8)
            if (report.isBlank()) return

            val isRealSession = settingsStore.isRealSession.first()
            val userId = settingsStore.supabaseUserId.first()
            val accessToken = settingsStore.supabaseToken.first()
            if (!isRealSession || userId.isBlank() || accessToken.isBlank()) return

            val safeStack = report.lineSequence()
                .filter { STACK_FRAME_PATTERN.matches(it) }
                .joinToString("\n")
                .take(MAX_CRASH_STACK_LENGTH)
            if (safeStack.isBlank()) return

            val preferences = getApplication<Application>()
                .getSharedPreferences("app_prefs", Application.MODE_PRIVATE)
            val today = java.text.SimpleDateFormat("yyyy-MM-dd", Locale.US)
                .format(java.util.Date())
            val storedDay = preferences.getString(KEY_CRASH_UPLOAD_DAY, null)
            val count = if (storedDay == today) {
                preferences.getInt(KEY_CRASH_UPLOAD_COUNT, 0)
            } else {
                0
            }
            if (count >= MAX_CRASH_UPLOADS_PER_DAY) return

            if (!preferences.edit()
                    .putString(KEY_CRASH_UPLOAD_DAY, today)
                    .putInt(KEY_CRASH_UPLOAD_COUNT, count + 1)
                    .commit()
            ) return

            RetrofitClient.apiService.uploadAppCrashReport(
                url = "${com.example.BuildConfig.SUPABASE_URL}/rest/v1/NewAppCrashReports",
                apiKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY,
                auth = "Bearer $accessToken",
                report = buildJsonObject {
                    put("app_version", com.example.BuildConfig.VERSION_NAME)
                    put("version_code", com.example.BuildConfig.VERSION_CODE)
                    put("android_sdk", Build.VERSION.SDK_INT)
                    put("device_model", Build.MODEL.orEmpty().take(120))
                    put("stack", safeStack)
                }
            )
        } catch (e: kotlinx.coroutines.CancellationException) {
            throw e
        } catch (_: Exception) {
            // Crash report upload is deliberately silent and best-effort.
        } finally {
            try {
                reportFile.delete()
            } catch (_: Exception) {
            }
        }
    }

    private companion object {
        const val KEY_CRASH_UPLOAD_DAY = "crash_upload_day"
        const val KEY_CRASH_UPLOAD_COUNT = "crash_upload_count"
        const val MAX_CRASH_UPLOADS_PER_DAY = 3
        const val MAX_CRASH_STACK_LENGTH = 8000
        val STACK_FRAME_PATTERN = Regex("""^\s*at [^\s(]+\([^)]*\)$""")
    }

    override fun onInit(status: Int) {
        if (status == TextToSpeech.SUCCESS) {
            val locale = Locale("ar")
            val result = tts?.setLanguage(locale)
            if (result != TextToSpeech.LANG_MISSING_DATA && result != TextToSpeech.LANG_NOT_SUPPORTED) {
                isTtsReady = true
                try {
                    tts?.setPitch(0.98f)
                    tts?.setSpeechRate(0.92f)

                    val voices = tts?.voices
                    val bestArabicVoice = voices?.filter { it.locale.language == "ar" }
                        ?.maxByOrNull { voice ->
                            var score = 0
                            if (voice.name.contains("network", ignoreCase = true)) score += 10
                            if (voice.name.contains("neural", ignoreCase = true)) score += 10
                            if (voice.name.contains("natural", ignoreCase = true)) score += 10
                            if (voice.quality == Voice.QUALITY_VERY_HIGH || voice.quality == Voice.QUALITY_HIGH) score += 5
                            score
                        }

                    if (bestArabicVoice != null) {
                        tts?.voice = bestArabicVoice
                        Log.d("TTS_DEBUG", "Selected natural Arabic voice: ${bestArabicVoice.name}")
                    }
                } catch (e: Exception) {
                    Log.w("TTS_DEBUG", "Voice selection fallback: ${e.message}")
                }
            }
        }
    }

    // --- Authentication Helper ---
    private suspend fun getAuthHeader(): String {
        val supabaseKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val isReal = settingsStore.isRealSession.first()
        val token = if (isReal) supabaseToken.first().ifEmpty { supabaseKey } else supabaseKey
        return "Bearer $token"
    }

    private fun resolveCurrentUnitId(unitsList: List<com.example.model.NewUnit>, unitName: String): String? {
        val match = unitsList.firstOrNull { it.name == unitName }
        if (match == null) {
            Log.w("UNIT_DEBUG", "resolveCurrentUnitId: no match for unitName='$unitName' among ${unitsList.map { it.id to it.name }}")
        }
        return match?.id
    }

    fun recordSkillPerformance(unitId: String, conceptText: String, sourceType: String, wasWeak: Boolean) {
        viewModelScope.launch(Dispatchers.IO) {
            updateSkillPerformance(unitId, conceptText, sourceType, wasWeak)
        }
    }

    suspend fun updateSkillPerformance(
        unitId: String,
        conceptText: String,
        sourceType: String,
        wasWeak: Boolean
    ) {
        Log.d("SKILL_DEBUG", "ENTER: unitId=$unitId concept='$conceptText' sourceType=$sourceType wasWeak=$wasWeak")

        if (!_newUnits.value.any { it.id == unitId }) {
            Log.e("SKILL_DEBUG", "ABORT: unit_id '$unitId' invalid or not yet loaded")
            return
        }

        val uId = userId.first()
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()

        val existing = try {
            RetrofitClient.apiService.getNewStudentSkillPerformance(
                "$url/rest/v1/NewStudentSkillPerformance", key, auth,
                userId = "eq.$uId", unitId = "eq.$unitId",
                conceptText = "eq.$conceptText", sourceType = "eq.$sourceType"
            ).firstOrNull()
        } catch (e: Exception) { null }

        val updated = NewStudentSkillPerformance(
            id = existing?.id,
            userId = uId, unitId = unitId, conceptText = conceptText, sourceType = sourceType,
            totalAttempts = (existing?.totalAttempts ?: 0) + 1,
            weakAttempts = (existing?.weakAttempts ?: 0) + (if (wasWeak) 1 else 0),
            lastUpdated = SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US).format(Date())
        )
        try {
            RetrofitClient.apiService.upsertNewStudentSkillPerformance(
                url = "$url/rest/v1/NewStudentSkillPerformance",
                apiKey = key,
                auth = auth,
                performance = updated
            )
            Log.d("SKILL_DEBUG", "SUCCESS upsert for concept='$conceptText'")
        } catch (e: HttpException) {
            val errorBody = e.response()?.errorBody()?.string()
            Log.e("SKILL_DEBUG", "HTTP ${e.code()} - $errorBody")
        } catch (e: Exception) {
            Log.e("SKILL_DEBUG", "FAILED: ${e.message}", e)
        }
    }

    // --- Authentication Actions ---
    fun login(emailInput: String, passInput: String, remember: Boolean = false) {
        viewModelScope.launch(Dispatchers.IO) {
            _isLoading.value = true
            _authMessage.value = null
            try {
                val email = if (emailInput.contains("@")) emailInput.trim() else "${emailInput.trim()}@nibras.sy"
                val pass = passInput.trim()
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY

                val response = RetrofitClient.apiService.supabaseLogin(
                    "$url/auth/v1/token?grant_type=password",
                    key,
                    mapOf("email" to email, "password" to pass)
                )
                val token = response.access_token ?: throw Exception("لم يتم استلام مفتاح الجلسة")
                val uId = response.user?.id ?: throw Exception("لم يتم استلام معرف المستخدم")
                val authHeader = "Bearer $token"

                val userRecords = try {
                    RetrofitClient.apiService.getUsers(
                        url = "$url/rest/v1/users", apiKey = key, auth = authHeader, idFilter = "eq.$uId"
                    )
                } catch (e: Exception) { emptyList<Map<String, JsonElement?>>() }

                var record = userRecords.firstOrNull()
                var resolvedGradeLevelId: String? = null
                var resolvedSubjectId: String? = null

                if (record == null) {
                    Log.w("MainViewModel", "User record missing in public.users, attempting auto-repair ID: $uId")
                    val fallbackName = email.substringBefore("@")
                    val localSelections = try {
                        Triple(country.first(), grade.first(), subject.first())
                    } catch (e: kotlinx.coroutines.CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        Log.w("MainViewModel", "Could not read local curriculum selections: ${e.javaClass.simpleName}")
                        Triple("", "", "")
                    }
                    val localCountryId = _newCountries.value.firstOrNull {
                        it.name == localSelections.first || it.code == "SY" || localSelections.first.contains(it.name)
                    }?.id
                    val localGradeLevelId = _newGradeLevels.value.firstOrNull {
                        it.name == localSelections.second || it.name.contains("الثالث الثانوي") || localSelections.second.contains(it.name)
                    }?.id
                    val localSubjectId = _newSubjects.value.firstOrNull {
                        it.name == localSelections.third || it.name.contains("رياضيات") || localSelections.third.contains(it.name)
                    }?.id

                    val userData = mapOf(
                        "id" to uId,
                        "name" to fallbackName,
                        "email" to email,
                        "country_id" to localCountryId,
                        "grade_level_id" to localGradeLevelId,
                        "subject_id" to localSubjectId
                    )

                    try {
                        RetrofitClient.apiService.insertUser("$url/rest/v1/users", key, authHeader, user = userData)
                        Log.i("MainViewModel", "Auto-created missing public.users row for existing Auth user $uId")
                        record = mapOf("id" to JsonPrimitive(uId), "role" to JsonPrimitive("student"), "name" to JsonPrimitive(fallbackName))
                    } catch (e: HttpException) {
                        val errorBody = e.response()?.errorBody()?.string()
                        Log.e("MainViewModel", "Auto-repair failed: HTTP ${e.code()}")
                    } catch (e: Exception) {
                        Log.e("MainViewModel", "Failed to auto-create missing public.users row: ${e.javaClass.simpleName}")
                    }
                } else {
                    resolvedGradeLevelId = (record["grade_level_id"] as? JsonPrimitive)?.content
                    resolvedSubjectId = (record["subject_id"] as? JsonPrimitive)?.content
                }

                val resolvedRole = record?.get("role")?.let { if (it is JsonPrimitive) it.content else it.toString() } ?: "student"
                val resolvedName = record?.get("name")?.let { if (it is JsonPrimitive) it.content else it.toString() } ?: email.substringBefore("@")
                val refreshToken = response.refresh_token ?: ""
                val expiresIn = response.expires_in ?: 3600L

                settingsStore.saveAuthData(token, uId, email, resolvedRole, remember, resolvedName, isRealSession = true, refreshToken = refreshToken, expiresIn = expiresIn)
                (getApplication<Application>() as? com.example.NibrasApp)?.activityTracker?.recordExplicitLogin()
                _authMessage.value = "تم تسجيل الدخول بنجاح!"

                loadCurriculumOptions(uId)

                // Sync Grade/Subject after curriculum options are loaded
                if (resolvedGradeLevelId != null) {
                    val matchedGrade = _newGradeLevels.value.firstOrNull { it.id == resolvedGradeLevelId }
                    val matchedSubject = _newSubjects.value.firstOrNull { it.name == resolvedSubjectId }
                    if (matchedGrade != null) {
                        settingsStore.saveSettings(
                            gemini = geminiApiKey.first(),
                            socratic = socraticMode.first(),
                            country = country.first(),
                            governorate = governorate.first(),
                            grade = matchedGrade.name,
                            subject = matchedSubject?.name ?: subject.first(),
                            unit = unit.first()
                        )
                    }
                }

            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: HttpException) {
                val code = e.code()
                val errorBody = try { e.response()?.errorBody()?.string().orEmpty() } catch (_: Exception) { "" }
                Log.e("ERROR_DEBUG", "Supabase Auth login HTTP error: HTTP $code - $errorBody", e)
                _authMessage.value = when {
                    code == 429 -> "محاولات كثيرة، أعد المحاولة بعد قليل"
                    code == 400 || code == 401 -> "رقم الهاتف أو كلمة المرور غير صحيحة"
                    else -> "حدث خطأ غير متوقع، حاول مرة أخرى"
                }
            } catch (e: java.net.UnknownHostException) {
                Log.e("ERROR_DEBUG", "Supabase Auth login network error: ${e.message}", e)
                _authMessage.value = "تعذر الاتصال بالخادم. تحقق من اتصالك بالإنترنت وحاول مجدداً"
            } catch (e: java.net.ConnectException) {
                Log.e("ERROR_DEBUG", "Supabase Auth login network error: ${e.message}", e)
                _authMessage.value = "تعذر الاتصال بالخادم. تحقق من اتصالك بالإنترنت وحاول مجدداً"
            } catch (e: java.net.SocketTimeoutException) {
                Log.e("ERROR_DEBUG", "Supabase Auth login network error: ${e.message}", e)
                _authMessage.value = "تعذر الاتصال بالخادم. تحقق من اتصالك بالإنترنت وحاول مجدداً"
            } catch (e: java.io.InterruptedIOException) {
                Log.e("ERROR_DEBUG", "Supabase Auth login network error: ${e.message}", e)
                _authMessage.value = "تعذر الاتصال بالخادم. تحقق من اتصالك بالإنترنت وحاول مجدداً"
            } catch (e: Exception) {
                Log.e("ERROR_DEBUG", "ERROR_DEBUG: Supabase Auth login unexpected error: ${e.javaClass.simpleName} - ${e.message}", e)
                _authMessage.value = "حدث خطأ غير متوقع، حاول مرة أخرى"
            } finally {
                _isLoading.value = false
            }
        }
    }

    fun registerStudent(name: String, emailOrPhone: String, password: String, confirmPassword: String, country: String, governorate: String, grade: String, subjectName: String, remember: Boolean = true) {
        viewModelScope.launch(Dispatchers.IO) {
            _isLoading.value = true
            _authMessage.value = null
            try {
                if (password != confirmPassword) {
                    _authMessage.value = "كلمة المرور غير متطابقة"
                    _isLoading.value = false
                    return@launch
                }
                if (password.length < 6) {
                    _authMessage.value = "يجب أن تكون كلمة المرور 6 أحرف على الأقل"
                    _isLoading.value = false
                    return@launch
                }

                val email = if (emailOrPhone.contains("@")) emailOrPhone.trim() else "${emailOrPhone.trim()}@nibras.sy"
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY

                val signupCountryId = _newCountries.value.firstOrNull { it.name == country || it.code == "SY" || country.contains(it.name) }?.id
                val signupGradeLevelId = _newGradeLevels.value.firstOrNull { it.name == grade || it.name.contains("الثالث الثانوي") || grade.contains(it.name) }?.id
                val signupSubjectId = _newSubjects.value.firstOrNull { it.name == subjectName || it.name.contains("رياضيات") || subjectName.contains(it.name) }?.id
                val phone = emailOrPhone.trim().takeIf { !it.contains("@") }
                val signupMetadata = buildJsonObject {
                    put("name", name.trim())
                    phone?.let { put("phone", it) }
                    signupCountryId?.let { put("country_id", it) }
                    signupGradeLevelId?.let { put("grade_level_id", it) }
                    signupSubjectId?.let { put("subject_id", it) }
                }

                val response = try {
                    RetrofitClient.apiService.supabaseSignup(
                        "$url/auth/v1/signup",
                        key,
                        buildJsonObject {
                            put("email", email)
                            put("password", password.trim())
                            put("data", signupMetadata)
                        }
                    )
                } catch (e: HttpException) {
                    val errorBody = e.response()?.errorBody()?.string()
                    Log.e("MainViewModel", "Supabase signup failed: HTTP ${e.code()}")
                    when {
                        e.code() == 422 || errorBody?.contains("already registered") == true -> throw Exception("هذا البريد/الهاتف مسجل مسبقاً")
                        e.code() == 429 -> throw Exception("تجاوزت حد المحاولات، يرجى المحاولة لاحقاً")
                        else -> throw e
                    }
                }

                val uId = response.user?.id ?: response.id ?: throw Exception("فشل استلام المعرف")
                val token = response.access_token
                val authHeader = "Bearer $token"

                // حلّ المعرّفات الفعلية (UUID) من القوائم المحمّلة مسبقاً من قاعدة البيانات
                val countryId = _newCountries.value.firstOrNull { it.name == country || it.code == "SY" || country.contains(it.name) }?.id
                val gradeLevelId = _newGradeLevels.value.firstOrNull { it.name == grade || it.name.contains("الثالث الثانوي") || grade.contains(it.name) }?.id
                val resolvedSubjectId = _newSubjects.value.firstOrNull { it.name == subjectName || it.name.contains("رياضيات") || subjectName.contains(it.name) }?.id

                if (gradeLevelId == null || resolvedSubjectId == null) {
                    Log.e("MainViewModel", "Cannot resolve grade_level_id or subject_id from loaded lists — registration data may be incomplete")
                }

                // إرسال الحقول المطابقة بالضبط لـ SQL Schema الخاص بك
                val userData = mapOf(
                    "id" to uId,
                    "name" to name.trim(),
                    "email" to email,
                    "country_id" to countryId,
                    "grade_level_id" to gradeLevelId,
                    "subject_id" to resolvedSubjectId
                )

                if (!token.isNullOrBlank()) {
                    try {
                        RetrofitClient.apiService.insertUser(
                            "$url/rest/v1/users",
                            key,
                            "Bearer $token",
                            user = userData
                        )
                        Log.d("MainViewModel", "Best-effort public.users insert completed")
                    } catch (e: HttpException) {
                        Log.w("MainViewModel", "Best-effort public.users insert failed: HTTP ${e.code()}")
                    } catch (e: Exception) {
                        Log.w("MainViewModel", "Best-effort public.users insert failed: ${e.javaClass.simpleName}")
                    }
                }

                val refreshToken = response.refresh_token ?: ""
                val expiresIn = response.expires_in ?: 3600L
                settingsStore.saveAuthData(token ?: "", uId, email, "student", remember, name.trim(), isRealSession = true, refreshToken = refreshToken, expiresIn = expiresIn)
                _authMessage.value = "تم تسجيل وحفظ حساب الطالب بنجاح! أهلاً بك 🎓"
                if (token != null) loadCurriculumOptions(uId)
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: HttpException) {
                val code = e.code()
                val errorBody = try { e.response()?.errorBody()?.string().orEmpty() } catch (_: Exception) { "" }
                Log.e("ERROR_DEBUG", "Supabase Auth signup HTTP error: HTTP $code")
                _authMessage.value = when {
                    code == 422 || errorBody.contains("already registered", ignoreCase = true) || errorBody.contains("User already registered", ignoreCase = true) -> "هذا البريد مسجّل مسبقاً"
                    code == 400 && (errorBody.contains("password", ignoreCase = true) || errorBody.contains("weak", ignoreCase = true)) -> "كلمة المرور ضعيفة، اختر كلمة أطول"
                    errorBody.contains("not confirmed", ignoreCase = true) -> "يرجى تأكيد بريدك الإلكتروني أولاً"
                    else -> "حدث خطأ غير متوقع، حاول مرة أخرى"
                }
            } catch (e: java.net.UnknownHostException) {
                Log.e("ERROR_DEBUG", "Supabase Auth signup network error")
                _authMessage.value = "تعذر الاتصال بالخادم. تحقق من اتصالك بالإنترنت وحاول مجدداً"
            } catch (e: java.net.ConnectException) {
                Log.e("ERROR_DEBUG", "Supabase Auth signup network error")
                _authMessage.value = "تعذر الاتصال بالخادم. تحقق من اتصالك بالإنترنت وحاول مجدداً"
            } catch (e: java.net.SocketTimeoutException) {
                Log.e("ERROR_DEBUG", "Supabase Auth signup network error")
                _authMessage.value = "تعذر الاتصال بالخادم. تحقق من اتصالك بالإنترنت وحاول مجدداً"
            } catch (e: java.io.InterruptedIOException) {
                Log.e("ERROR_DEBUG", "Supabase Auth signup network error")
                _authMessage.value = "تعذر الاتصال بالخادم. تحقق من اتصالك بالإنترنت وحاول مجدداً"
            } catch (e: Exception) {
                Log.e("ERROR_DEBUG", "Supabase Auth signup unexpected error: ${e.javaClass.simpleName}")
                _authMessage.value = "حدث خطأ غير متوقع، حاول مرة أخرى"
            } finally { _isLoading.value = false }
        }
    }

    fun logout() {
        viewModelScope.launch(Dispatchers.IO) {
            val failures = clearLocalSessionData(flushActivity = true)
            _authMessage.value = if (failures.isEmpty()) {
                "تم تسجيل الخروج"
            } else {
                "تم تسجيل الخروج، لكن تعذّر مسح بعض البيانات المحلية."
            }
        }
    }

    val isDeletingAccount = kotlinx.coroutines.flow.MutableStateFlow(false)
    val deleteAccountMessage = kotlinx.coroutines.flow.MutableStateFlow<String?>(null)

    fun clearDeleteAccountMessage() {
        deleteAccountMessage.value = null
    }

    fun deleteAccount(password: String) {
        viewModelScope.launch(Dispatchers.IO) {
            deleteAccountMessage.value = null
            if (password.isBlank()) {
                deleteAccountMessage.value = "أدخل كلمة المرور للمتابعة."
                return@launch
            }

            isDeletingAccount.value = true
            try {
                val token = settingsStore.supabaseToken.first()
                if (!settingsStore.isRealSession.first() || token.isBlank()) {
                    throw IllegalStateException("No authenticated session")
                }
                val response = RetrofitClient.apiService.deleteAccount(
                    url = "${com.example.BuildConfig.SUPABASE_URL}/functions/v1/delete-account",
                    apiKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY,
                    auth = "Bearer $token",
                    request = buildJsonObject { put("password", password) }
                )
                if (response["ok"] != JsonPrimitive(true)) {
                    deleteAccountMessage.value = "تعذّر حذف الحساب. حاول مرة أخرى."
                    return@launch
                }

                val failures = clearLocalSessionData(flushActivity = false)
                _authMessage.value = if (failures.isEmpty()) {
                    "تم حذف حسابك"
                } else {
                    "تم حذف حسابك، لكن تعذّر مسح بعض البيانات المحلية."
                }
            } catch (e: HttpException) {
                deleteAccountMessage.value = if (e.code() == 403) {
                    "كلمة المرور غير صحيحة"
                } else {
                    "تعذّر حذف الحساب. حاول مرة أخرى."
                }
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (_: Exception) {
                deleteAccountMessage.value = "تعذّر حذف الحساب. حاول مرة أخرى."
            } finally {
                isDeletingAccount.value = false
            }
        }
    }

    private suspend fun clearLocalSessionData(flushActivity: Boolean): List<Exception> {
        val failures = mutableListOf<Exception>()
        suspend fun attempt(action: suspend () -> Unit) {
            try {
                action()
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                failures += e
                Log.e("LOCAL_CLEANUP", "Local data cleanup failed: ${e.javaClass.simpleName}")
            }
        }

        val tracker = (getApplication<Application>() as? com.example.NibrasApp)?.activityTracker
        if (flushActivity) attempt { tracker?.recordLogout() }
        attempt { tracker?.stopWithoutSending() }
        attempt {
            syncMutex.withLock {
                attempt { settingsStore.clearAll() }
                attempt { database.clearAllTables() }
            }
        }
        attempt {
            val cacheFiles = getApplication<Application>().cacheDir.listFiles()
                ?: throw java.io.IOException("Unable to list app cache")
            cacheFiles.forEach { file ->
                if (!file.deleteRecursively()) {
                    throw java.io.IOException("Unable to delete app cache entry")
                }
            }
        }

        clearRuntimeSessionData()
        return failures
    }

    private fun clearRuntimeSessionData() {
        _isLoading.value = false
        _messages.value = listOf(ChatMessage(text = "أهلاً بك! أنا الأستاذ نبراس الذكي. كيف أساعدك اليوم؟", isFromUser = false))
        _authMessage.value = null
        _isSessionExpired.value = false
        _trainingError.value = null
        _familyError.value = null
        _quizError.value = null
        _newCountries.value = emptyList()
        _newGradeLevels.value = emptyList()
        _newSubjects.value = emptyList()
        _newUnits.value = emptyList()
        _isCurriculumUsingCache.value = false
        _isCurriculumLoading.value = false
        _curriculumError.value = null
        _unitSubmenuError.value = null
        _availableUnitsList.value = emptyList()
        _unitProgressMap.value = emptyMap()
        _unitPointsSummaryMap.value = emptyMap()
        _unitLessonsCountMap.value = emptyMap()
        _unitTheorySectionIdsMap.value = emptyMap()
        _unitPracticeSectionIdsMap.value = emptyMap()
        _unitSubmenuCacheMap.value = emptyMap()
        _userUnitSummariesCacheMap.value = emptyMap()
        _unitLessons.value = emptyList()
        _unitMindMap.value = null
        _unitReview.value = null
        _unitQuiz.value = null
        _unitProgress.value = null
        _exerciseAttemptsMap.value = emptyMap()
        _lessonPracticePoints.value = emptyMap()
        _lastPosition.value = null
        _currentExerciseId.value = null
        _trainingExercise.value = null
        _exerciseStations.value = emptyList()
        _currentStationIndex.value = 0
        _trainingPoints.value = 0
        _exerciseStationsCache.value = emptyMap()
        _exerciseFirstAttemptsMap.value = emptyMap()
        _exerciseResult.value = null
        _selectedChoiceIndex.value = null
        _isAnswerSubmitted.value = false
        _isCurrentStationSkipped.value = false
        _stationHintLevels.value = emptyMap()
        _stationSkips.value = emptySet()
        _stationCorrectness.value = emptyMap()
        _forumPosts.value = emptyList()
        _selectedPost.value = null
        _currentReplies.value = emptyList()
        _forumBanned.value = false
        _forumMessage.value = null
        _likedPostIds.value = emptySet()
        _studentUsers.value = emptyList()
        _adminQuestionBanks.value = emptyList()
        _exerciseFamilies.value = emptyList()
        _familyExercises.value = emptyList()
        _allUnitExercises.value = emptyList()
        _quizQuestions.value = emptyList()
        _lessonDetailUiState.value = LessonDetailUiState.Loading
        _availableTests.value = emptyList()
        _currentTestSections.value = emptyList()
        _currentTestQuestionsBySection.value = emptyMap()
        _currentTestAttempt.value = null
        _testContentError.value = null
        _pastPapers.value = emptyList()
        _pastPaperQuestions.value = emptyList()
        _aiTestGenState.value = AiTestGenState.Idle
        _currentAiTest.value = null
        currentAiTestSessionId = ""
        _unitBankCounts.value = emptyMap()
        _hideAskNibrasFab.value = false
        _isPrechecked.value = false
        _usersNamesMap.value = emptyMap()
        _forumReports.value = emptyList()
        _adminMessage.value = null
        _lastClassification.value = null
        _activeExerciseContext.value = null
        _pendingTheoryCheckConcept.value = null
        _currentlySpeakingText.value = null
        aiTestJob?.cancel()
        try {
            tts?.stop()
        } catch (_: Exception) {
        }
    }

    private fun isLessonListSection(section: NewLessonSection): Boolean {
        val docType = section.newDocuments?.doc_type?.lowercase() ?: ""
        return docType != "exercise"
    }

    private fun loadCurriculumCacheFromDisk() {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val cStr = settingsStore.curriculumCacheCountries.first()
                val gStr = settingsStore.curriculumCacheGrades.first()
                val sStr = settingsStore.curriculumCacheSubjects.first()
                val uStr = settingsStore.curriculumCacheUnits.first()
                val secStr = settingsStore.curriculumCacheSections.first()
                val subCacheStr = settingsStore.unitSubmenuCache.first()
                val userSumStr = settingsStore.userUnitSummariesCache.first()

                val json = Json { ignoreUnknownKeys = true }

                if (cStr.isNotBlank()) {
                    val list = json.decodeFromString<List<NewCountry>>(cStr)
                    if (list.isNotEmpty()) _newCountries.value = list
                }
                if (gStr.isNotBlank()) {
                    val list = json.decodeFromString<List<NewGradeLevel>>(gStr)
                    if (list.isNotEmpty()) _newGradeLevels.value = list
                }
                if (sStr.isNotBlank()) {
                    val list = json.decodeFromString<List<NewSubject>>(sStr)
                    if (list.isNotEmpty()) _newSubjects.value = list
                }
                if (uStr.isNotBlank()) {
                    val list = json.decodeFromString<List<NewUnit>>(uStr)
                    if (list.isNotEmpty()) {
                        _newUnits.value = list
                        _availableUnitsList.value = list.map { it.name }
                    }
                }
                if (secStr.isNotBlank()) {
                    val list = json.decodeFromString<List<NewLessonSection>>(secStr)
                    if (list.isNotEmpty()) {
                        val theoryMap = list.filter { isLessonListSection(it) && !it.isPracticeOnly }
                            .groupBy { it.unitId }
                            .mapValues { (_, sections) -> sections.map { it.id }.toSet() }
                        val practiceMap = list.filter { isLessonListSection(it) && it.isPracticeOnly }
                            .groupBy { it.unitId }
                            .mapValues { (_, sections) -> sections.map { it.id }.toSet() }
                        _unitTheorySectionIdsMap.value = theoryMap
                        _unitPracticeSectionIdsMap.value = practiceMap
                        _unitLessonsCountMap.value = _newUnits.value.associate { it.id to (theoryMap[it.id]?.size ?: 0) }
                    }
                }
                if (subCacheStr.isNotBlank()) {
                    val map = json.decodeFromString<Map<String, CachedUnitSubmenu>>(subCacheStr)
                    _unitSubmenuCacheMap.value = map
                }
                if (userSumStr.isNotBlank()) {
                    val map = json.decodeFromString<Map<String, UnitPointsSummary>>(userSumStr)
                    _userUnitSummariesCacheMap.value = map
                }

                if (_newUnits.value.isNotEmpty()) {
                    _isCurriculumUsingCache.value = true
                }
            } catch (e: Exception) {
                Log.e("MainViewModel", "Failed to load curriculum cache from disk: ${e.message}")
            }
        }
    }

    // --- Curriculum Management ---
    fun loadCurriculumOptions(forcedUserId: String? = null) {
        curriculumJob?.cancel()
        curriculumJob = viewModelScope.launch(Dispatchers.IO) {
            val uId = forcedUserId ?: userId.first()

            _isCurriculumLoading.value = true
            _curriculumError.value = null
            try {
                kotlinx.coroutines.withTimeout(60_000) {
                    val url = com.example.BuildConfig.SUPABASE_URL
                    val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                    val auth = getAuthHeader()

                    // 1. Fetch Metadata (Sequential because of dependencies)
                    val countries = try {
                        RetrofitClient.apiService.getNewCountries("$url/rest/v1/NewCountries", key, auth)
                    } catch (e: HttpException) {
                        if (e.code() == 401 && settingsStore.isRealSession.first()) _isSessionExpired.value = true
                        throw e
                    } catch (e: Exception) {
                        null
                    }

                    if (!countries.isNullOrEmpty()) {
                        _newCountries.value = countries
                    }
                    val effectiveCountries = _newCountries.value.ifEmpty { countries.orEmpty() }
                    val countryObj = effectiveCountries.find { it.code == "SY" } ?: effectiveCountries.firstOrNull()

                    if (countryObj == null) {
                        if (_newUnits.value.isEmpty()) {
                            _curriculumError.value = "تعذّر جلب قائمة الدول."
                        } else {
                            _isCurriculumUsingCache.value = true
                        }
                        _isCurriculumLoading.value = false
                        return@withTimeout
                    }

                    val gradeLevels = try {
                        val filtered = RetrofitClient.apiService.getNewGradeLevels("$url/rest/v1/NewGradeLevels", key, auth, "eq.${countryObj.id}")
                        if (filtered.isNotEmpty()) filtered else RetrofitClient.apiService.getNewGradeLevels("$url/rest/v1/NewGradeLevels", key, auth, select = "*")
                    } catch (e: Exception) {
                        try { RetrofitClient.apiService.getNewGradeLevels("$url/rest/v1/NewGradeLevels", key, auth, select = "*") } catch (_: Exception) { null }
                    }

                    if (!gradeLevels.isNullOrEmpty()) {
                        _newGradeLevels.value = gradeLevels
                    }
                    val effectiveGradeLevels = _newGradeLevels.value.ifEmpty { gradeLevels.orEmpty() }
                    val gradeLevelObj = effectiveGradeLevels.find { it.name.contains("الثالث الثانوي") } ?: effectiveGradeLevels.firstOrNull()

                    if (gradeLevelObj == null) {
                        if (_newUnits.value.isEmpty()) {
                            _curriculumError.value = "تعذّر جلب قائمة المراحل الدراسية."
                        } else {
                            _isCurriculumUsingCache.value = true
                        }
                        _isCurriculumLoading.value = false
                        return@withTimeout
                    }

                    val subjs = try {
                        val filtered = RetrofitClient.apiService.getNewSubjects("$url/rest/v1/NewSubjects", key, auth, "eq.${gradeLevelObj.id}")
                        if (filtered.isNotEmpty()) filtered else RetrofitClient.apiService.getNewSubjects("$url/rest/v1/NewSubjects", key, auth, select = "*")
                    } catch (e: Exception) {
                        try { RetrofitClient.apiService.getNewSubjects("$url/rest/v1/NewSubjects", key, auth, select = "*") } catch (_: Exception) { null }
                    }

                    if (!subjs.isNullOrEmpty()) {
                        _newSubjects.value = subjs
                    }
                    val effectiveSubjs = _newSubjects.value.ifEmpty { subjs.orEmpty() }
                    val currentSubject = effectiveSubjs.find { it.name == subject.first().ifEmpty { "الرياضيات" } } ?: effectiveSubjs.firstOrNull()

                    if (currentSubject == null) {
                        if (_newUnits.value.isEmpty()) {
                            _curriculumError.value = "تعذّر جلب قائمة المواد الدراسية."
                        } else {
                            _isCurriculumUsingCache.value = true
                        }
                        _isCurriculumLoading.value = false
                        return@withTimeout
                    }

                    val units = try {
                        RetrofitClient.apiService.getNewUnits("$url/rest/v1/NewUnits", key, auth, "eq.${currentSubject.id}")
                    } catch (e: Exception) { null }

                    if (!units.isNullOrEmpty()) {
                        _newUnits.value = units
                        _availableUnitsList.value = units.map { it.name }
                    }
                    val effectiveUnits = _newUnits.value.ifEmpty { units.orEmpty() }

                    if (effectiveUnits.isEmpty()) {
                        if (_newUnits.value.isEmpty()) {
                            _curriculumError.value = "لا توجد وحدات متاحة لهذه المادة حالياً."
                        } else {
                            _isCurriculumUsingCache.value = true
                        }
                        _isCurriculumLoading.value = false
                        return@withTimeout
                    }

                    // 2. Optimized Data Fetching (BULK + PARALLEL)
                    val unitIds = effectiveUnits.map { it.id }
                    val unitIdsFilter = "in.(${unitIds.joinToString(",")})"

                    val allProgressDeferred = async {
                        try {
                            RetrofitClient.apiService.getNewStudentUnitProgress("$url/rest/v1/NewStudentUnitProgress", key, auth, "eq.$uId")
                        } catch (e: Exception) { null }
                    }

                    val allSectionsDeferred = async {
                        try {
                            RetrofitClient.apiService.getNewLessonSections("$url/rest/v1/NewLessonSections", key, auth, unitId = unitIdsFilter)
                        } catch (e: Exception) { null }
                    }

                    val allExerciseAttemptsDeferred = async {
                        try {
                            RetrofitClient.apiService.getNewStudentExerciseAttempts(
                                "$url/rest/v1/NewStudentExerciseAttempts", key, auth, userId = "eq.$uId"
                            )
                        } catch (e: Exception) {
                            Log.e("MainViewModel", "Failed to fetch exercise attempts for unit summaries", e)
                            emptyList()
                        }
                    }

                    val allProgress = allProgressDeferred.await()
                    val allSections = allSectionsDeferred.await()
                    val allExerciseAttempts = allExerciseAttemptsDeferred.await()

                    if (allProgress != null) {
                        val pMap = allProgress.associateBy { it.unitId ?: "" }
                        _unitProgressMap.value = pMap
                    }

                    var progressCounts: Map<String, UnitProgressCounts> = emptyMap()
                    if (!allSections.isNullOrEmpty()) {
                        val theoryMap = allSections.filter { isLessonListSection(it) && !it.isPracticeOnly }
                            .groupBy { it.unitId }
                            .mapValues { (_, sections) -> sections.map { it.id }.toSet() }

                        val practiceMap = allSections.filter { isLessonListSection(it) && it.isPracticeOnly }
                            .groupBy { it.unitId }
                            .mapValues { (_, sections) -> sections.map { it.id }.toSet() }

                        _unitTheorySectionIdsMap.value = theoryMap
                        _unitPracticeSectionIdsMap.value = practiceMap
                        _unitLessonsCountMap.value = effectiveUnits.associate { it.id to (theoryMap[it.id]?.size ?: 0) }

                        progressCounts = try {
                            calculateUnitProgressCounts(
                                effectiveUnits.map { it.id },
                                allSections,
                                allExerciseAttempts,
                                _unitProgressMap.value.mapValues { it.value.completedSectionIds.orEmpty() }
                            )
                        } catch (e: Exception) {
                            Log.e("MainViewModel", "Failed to calculate unit practice progress", e)
                            emptyMap()
                        }

                        // Save stripped lightweight cache
                        val json = Json { ignoreUnknownKeys = true }
                        val strippedSections = allSections.map { sec ->
                            sec.copy(
                                content = "",
                                guidance = null,
                                notes = null,
                                traps = null,
                                examGuidance = null,
                                exampleText = null,
                                solutionText = null,
                                extraExampleText = null,
                                extraSolutionText = null,
                                analysisAdditions = null,
                                analysisRephrasedContent = null
                            )
                        }
                        settingsStore.saveCurriculumCache(
                            countriesJson = json.encodeToString(effectiveCountries),
                            gradesJson = json.encodeToString(effectiveGradeLevels),
                            subjectsJson = json.encodeToString(effectiveSubjs),
                            unitsJson = json.encodeToString(effectiveUnits),
                            sectionsJson = json.encodeToString(strippedSections)
                        )
                        _isCurriculumUsingCache.value = false
                        _curriculumError.value = null
                    } else if (_newUnits.value.isNotEmpty()) {
                        _isCurriculumUsingCache.value = true
                    }

                    // 4. Compute Summaries (Fast)
                    val pMap = _unitProgressMap.value
                    val theoryMap = _unitTheorySectionIdsMap.value
                    val sMap = effectiveUnits.associate { u ->
                        val p = pMap[u.id]
                        val tIds = theoryMap[u.id].orEmpty()
                        val completionCounts = progressCounts[u.id] ?: UnitProgressCalculator.calculate(
                            theorySectionIds = tIds,
                            completedSectionIds = p?.completedSectionIds.orEmpty(),
                            stationCountsByExercise = emptyMap(),
                            completedExerciseIds = emptySet()
                        )
                        val lessonPoints = completionCounts.completedLessons * 5
                        val totalTrainerPoints = p?.trainerPoints ?: lessonPoints

                        u.id to UnitPointsSummary(
                            lessonPoints = lessonPoints,
                            exercisePoints = (totalTrainerPoints - lessonPoints).coerceAtLeast(0),
                            totalPoints = totalTrainerPoints,
                            completedLessons = completionCounts.completedLessons,
                            totalLessons = completionCounts.totalLessons,
                            completedPractice = completionCounts.completedPractice,
                            totalPractice = completionCounts.totalPractice
                        )
                    }
                    _unitPointsSummaryMap.value = sMap
                }
            } catch (e: kotlinx.coroutines.TimeoutCancellationException) {
                Log.e("MainViewModel", "Curriculum loading timed out after 60s")
                _curriculumError.value = "انتهت مهلة التحميل (60 ثانية). يرجى التأكد من سرعة الإنترنت."
                if (_newUnits.value.isNotEmpty()) _isCurriculumUsingCache.value = true
            } catch (e: kotlinx.coroutines.CancellationException) {
                Log.d("MainViewModel", "Curriculum loading cancelled (normal behavior on re-trigger)")
            } catch (e: HttpException) {
                Log.e("MainViewModel", "HTTP error in curriculum loading", e)
                _curriculumError.value = if (e.code() == 401) "انتهت صلاحية الجلسة، يرجى تسجيل الدخول مجدداً" else "خطأ في السيرفر (${e.code()})"
                if (_newUnits.value.isNotEmpty()) _isCurriculumUsingCache.value = true
            } catch (e: Exception) {
                Log.e("MainViewModel", "General load curriculum error", e)
                val appError = ErrorMapper.toAppError(e)
                _curriculumError.value = ErrorMessages.userMessage(appError)
                if (_newUnits.value.isNotEmpty()) _isCurriculumUsingCache.value = true
            } finally { _isCurriculumLoading.value = false }
        }
    }

    fun fetchUnitSubmenu(unitId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            _isCurriculumLoading.value = true
            _unitSubmenuError.value = null
            var fetchSuccess = false
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()

                // Parallel fetching for submenu details
                val lessonsDef = async {
                    try {
                        RetrofitClient.apiService.getNewLessonSections("$url/rest/v1/NewLessonSections", key, auth, select = "*,NewDocuments!inner(*)", unitId = "eq.$unitId")
                            .filter { it.newDocuments?.is_published == true }
                            .filter { isLessonListSection(it) }
                    } catch (e: Exception) { null }
                }

                val uId = userId.first()
                val progressDef = async {
                    if (uId.isNotBlank()) try { RetrofitClient.apiService.getNewStudentUnitProgress("$url/rest/v1/NewStudentUnitProgress", key, auth, "eq.$uId", "eq.$unitId").firstOrNull() } catch(e:Exception){ null }
                    else null
                }

                val attemptsDef = async {
                    if (uId.isNotBlank()) {
                        try {
                            RetrofitClient.apiService.getNewStudentExerciseAttempts("$url/rest/v1/NewStudentExerciseAttempts", key, auth, userId = "eq.$uId")
                        } catch (e: Exception) { emptyList<NewStudentExerciseAttempt>() }
                    } else emptyList()
                }

                val fetchedLessons = lessonsDef.await()
                val p = progressDef.await()
                val attemptsList = attemptsDef.await()

                if (fetchedLessons != null) {
                    fetchSuccess = true
                    val sortedLessons = fetchedLessons.sortedBy { it.orderIndex }
                    _unitLessons.value = sortedLessons
                    val theorySectionIds = sortedLessons.filterNot { it.isPracticeOnly }.map { it.id }.toSet()
                    val practiceSectionIds = sortedLessons.filter { it.isPracticeOnly }.map { it.id }.toSet()
                    _unitTheorySectionIdsMap.update { it + (unitId to theorySectionIds) }
                    _unitPracticeSectionIdsMap.update { it + (unitId to practiceSectionIds) }
                    _unitLessonsCountMap.update { it + (unitId to theorySectionIds.size) }

                    // build last-attempt map and first-attempt map
                    val attemptsByExercise = attemptsList.filter { it.completedAt != null }.groupBy { it.exerciseId ?: "" }
                    val lastMap = attemptsByExercise.mapValues { entry -> entry.value.maxByOrNull { it.completedAt!! }!! }
                    val firstMap = attemptsByExercise.mapValues { entry -> entry.value.minByOrNull { it.completedAt!! }!! }
                    _exerciseAttemptsMap.value = lastMap.mapValues { it.value }
                    _exerciseFirstAttemptsMap.value = firstMap.mapValues { it.value }

                    // compute per-section practice points
                    try {
                        sortedLessons.forEach { section ->
                            val exercises = try {
                                RetrofitClient.apiService.getNewLessonSectionExercises("$url/rest/v1/NewLessonSectionExercises", key, auth, sectionId = "eq.${section.id}")
                            } catch (e: Exception) { emptyList<NewLessonSectionExercise>() }

                            val firstAttemptsForSection = exercises.mapNotNull { ex -> attemptsByExercise[ex.id]?.minByOrNull { it.completedAt ?: "" } }
                            val maxPts = firstAttemptsForSection.maxOfOrNull { it.totalPointsAwarded ?: 0 } ?: 0
                            if (maxPts > 0) _lessonPracticePoints.update { it + (section.id to maxOf(it[section.id] ?: 0, maxPts)) }
                        }
                    } catch (e: Exception) { Log.e("MainViewModel", "compute per-section practice points failed", e) }

                    _unitProgress.value = p
                    if (p != null) {
                        _unitProgressMap.update { it + (unitId to p) }
                        if (p.lastPosition != null && p.lastPosition !is JsonNull) {
                            try { _lastPosition.value = Json.decodeFromJsonElement<LastPosition>(p.lastPosition) } catch(e:Exception){}
                        }
                    }
                    try {
                        computeUnitPointsSummary(unitId, p ?: NewStudentUnitProgress(userId = uId, unitId = unitId))
                    } catch (e: Exception) {
                        Log.e("MainViewModel", "Failed to calculate unit progress summary for $unitId", e)
                    }

                    // Sub-metadata in parallel
                    val fetchedMindMap = try { RetrofitClient.apiService.getNewUnitMindMaps("$url/rest/v1/NewUnitMindMaps", key, auth, unitId = "eq.$unitId").firstOrNull() } catch(e:Exception){ null }
                    val fetchedReview = try { RetrofitClient.apiService.getNewUnitComprehensiveReviews("$url/rest/v1/NewUnitComprehensiveReviews", key, auth, unitId = "eq.$unitId").firstOrNull() } catch(e:Exception){ null }
                    val fetchedQuiz = try { RetrofitClient.apiService.getNewUnitQuizzes("$url/rest/v1/NewUnitQuizzes", key, auth, unitId = "eq.$unitId").firstOrNull() } catch(e:Exception){ null }
                    val fetchedFamilies = try { RetrofitClient.apiService.getNewExerciseFamilies("$url/rest/v1/NewExerciseFamilies", key, auth, unitId = "eq.$unitId") } catch(e:Exception){ emptyList<com.example.model.NewExerciseFamily>() }

                    _unitMindMap.value = fetchedMindMap
                    _unitReview.value = fetchedReview
                    _unitQuiz.value = fetchedQuiz
                    _exerciseFamilies.value = fetchedFamilies

                    // Save stripped lessons & station availability flags for this unit
                    val strippedLessons = sortedLessons.map { sec ->
                        sec.copy(
                            content = "",
                            guidance = null,
                            notes = null,
                            traps = null,
                            examGuidance = null,
                            exampleText = null,
                            solutionText = null,
                            extraExampleText = null,
                            extraSolutionText = null,
                            analysisAdditions = null,
                            analysisRephrasedContent = null
                        )
                    }
                    val cachedSubmenu = CachedUnitSubmenu(
                        unitId = unitId,
                        lessons = strippedLessons,
                        hasMindMap = fetchedMindMap != null,
                        hasReview = fetchedReview != null,
                        hasQuiz = fetchedQuiz != null,
                        quizId = fetchedQuiz?.id
                    )
                    _unitSubmenuCacheMap.update { it + (unitId to cachedSubmenu) }
                    val json = Json { ignoreUnknownKeys = true }
                    settingsStore.saveUnitSubmenuCache(json.encodeToString(_unitSubmenuCacheMap.value))

                    if (com.example.BuildConfig.DEBUG) {
                        Log.d("UNIT_SUBMENU_DEBUG", "Saved unit $unitId cache: lessons=${strippedLessons.size}, hasMindMap=${fetchedMindMap != null}, hasReview=${fetchedReview != null}, hasQuiz=${fetchedQuiz != null}")
                    }
                    _unitSubmenuError.value = null
                }
            } catch (e: Exception) {
                Log.e("MainViewModel", "fetchUnitSubmenu error", e)
            }

            if (!fetchSuccess) {
                val cached = _unitSubmenuCacheMap.value[unitId]
                if (cached != null) {
                    _unitLessons.value = cached.lessons
                    _isCurriculumUsingCache.value = true
                    _unitSubmenuError.value = null
                    if (com.example.BuildConfig.DEBUG) {
                        Log.d("UNIT_SUBMENU_DEBUG", "Loaded unit $unitId cache: lessons=${cached.lessons.size}, hasMindMap=${cached.hasMindMap}, hasReview=${cached.hasReview}, hasQuiz=${cached.hasQuiz}")
                    }
                } else {
                    _unitSubmenuError.value = "تعذّر تحميل دروس هذه الوحدة، تحقق من الاتصال"
                }
            }

            _isCurriculumLoading.value = false
        }
    }

    suspend fun computeUnitAchievementMetrics(unitId: String): UnitAchievementMetrics {
        val uId = userId.first()
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        val sections = try {
            RetrofitClient.apiService.getNewLessonSections(
                "$url/rest/v1/NewLessonSections", key, auth, unitId = "eq.$unitId"
            ).filter { isLessonListSection(it) }
        } catch (e: Exception) {
            Log.e("MainViewModel", "Failed to fetch sections for achievement metrics", e)
            emptyList()
        }
        val progress = try {
            RetrofitClient.apiService.getNewStudentUnitProgress(
                "$url/rest/v1/NewStudentUnitProgress", key, auth, userId = "eq.$uId", unitId = "eq.$unitId"
            ).firstOrNull()
        } catch (e: Exception) {
            Log.e("MainViewModel", "Failed to fetch unit progress for achievement metrics", e)
            null
        }
        val attempts = try {
            RetrofitClient.apiService.getNewStudentExerciseAttempts(
                "$url/rest/v1/NewStudentExerciseAttempts", key, auth, userId = "eq.$uId"
            ).filter { it.completedAt != null }
        } catch (e: Exception) {
            Log.e("MainViewModel", "Failed to fetch exercise attempts for achievement metrics", e)
            emptyList()
        }
        val completionCounts = calculateUnitProgressCounts(
            listOf(unitId),
            sections,
            attempts,
            mapOf(unitId to progress?.completedSectionIds.orEmpty())
        )[unitId]
            ?: UnitProgressCounts()
        val metrics = UnitAchievementMetrics(
            completionPercent = completionCounts.completionPercent,
            totalPoints = progress?.trainerPoints ?: 0,
            pointsQualityAvgPercent = -1
        )
        Log.d("METRICS_DEBUG", "Unit $unitId Metrics: $metrics")

        return metrics
    }

    fun fetchLessonDetails(sectionId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            _lessonDetailUiState.value = LessonDetailUiState.Loading
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                val s = RetrofitClient.apiService.getNewLessonSections("$url/rest/v1/NewLessonSections", key, auth, id = "eq.$sectionId").firstOrNull() ?: return@launch
                if (s.isPracticeOnly) {
                    val exs = RetrofitClient.apiService.getNewLessonSectionExercises("$url/rest/v1/NewLessonSectionExercises", key, auth, sectionId = "eq.$sectionId")
                    val res = exs.map { ExerciseWithStations(it, try { RetrofitClient.apiService.getNewExerciseStations("$url/rest/v1/NewExerciseStations", key, auth, "eq.${it.id}") } catch(e:Exception){ emptyList() }) }
                    _lessonDetailUiState.value = LessonDetailUiState.PracticeSuccess(s, res)
                } else _lessonDetailUiState.value = LessonDetailUiState.TheorySuccess(s)
            } catch (e: Exception) { _lessonDetailUiState.value = LessonDetailUiState.Error("خطأ في التحميل") }
        }
    }

    fun toggleSectionCompleted(sectionId: String, unitId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val uId = userId.first(); if (uId.isBlank()) return@launch
                val curr = _unitProgressMap.value[unitId] ?: _unitProgress.value ?: NewStudentUnitProgress(userId = uId, unitId = unitId)
                val nl = curr.completedSectionIds?.toMutableList() ?: mutableListOf(); val added = !nl.contains(sectionId)
                if (added) nl.add(sectionId) else nl.remove(sectionId)
                val upd = curr.copy(
                    completedSectionIds = nl,
                    lastActive = SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US).format(Date()),
                    lastPosition = if(added) null else curr.lastPosition
                )
                _unitProgressMap.update { it + (unitId to upd) }
                if (_unitProgress.value?.unitId == unitId) _unitProgress.value = upd

                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                try {
                    RetrofitClient.apiService.upsertNewStudentUnitProgress(url = "$url/rest/v1/NewStudentUnitProgress", apiKey = key, auth = auth, progress = upd)
                    pendingSyncDao.deleteUnitProgressOp(uId, unitId)
                } catch (e: Exception) {
                    val code = (e as? HttpException)?.code()
                    if (code == 401) _isSessionExpired.value = true
                    pendingSyncDao.insertOp(PendingSyncEntity(userId = uId, opType = "C", payloadJson = Json.encodeToString(upd), clientUuid = java.util.UUID.randomUUID().toString(), unitId = unitId))
                }
                refreshUnitProgressFromPersistentSources(unitId)
                syncPendingOps()
            } catch (e: Exception) { Log.e("MainViewModel", "Toggle completed failed", e) }
        }
    }

    suspend fun resolveUnitIdForLesson(sectionId: String): String {
        if (sectionId.isBlank()) return ""
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        return try {
            RetrofitClient.apiService.getNewLessonSections("$url/rest/v1/NewLessonSections", key, auth, id = "eq.$sectionId").firstOrNull()?.unitId ?: ""
        } catch (e: Exception) {
            ""
        }
    }

    suspend fun resolveUnitIdForExercise(exerciseId: String): String {
        if (exerciseId.isBlank()) return ""
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        return try {
            val ex = RetrofitClient.apiService.getNewLessonSectionExercises("$url/rest/v1/NewLessonSectionExercises", key, auth, select = "*").find { it.id == exerciseId } ?: return ""
            resolveUnitIdForSection(ex.sectionId ?: "")
        } catch (e: Exception) { "" }
    }

    private suspend fun resolveUnitIdForSection(sectionId: String): String {
        if (sectionId.isBlank()) return ""
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        return try {
            RetrofitClient.apiService.getNewLessonSections("$url/rest/v1/NewLessonSections", key, auth, id = "eq.$sectionId").firstOrNull()?.unitId ?: ""
        } catch (e: Exception) { "" }
    }

    fun updateLastPosition(unitId: String, position: LastPosition?) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                Log.d("UNIT_DEBUG", "updateLastPosition -> unit_id being sent: '$unitId' | currentUnitName: '${unit.first()}' | matched from _newUnits: ${_newUnits.value.any { it.id == unitId }}")

                if (!_newUnits.value.any { it.id == unitId }) {
                    Log.e("UNIT_DEBUG", "Aborting updateLastPosition: unit_id '$unitId' is invalid or not yet loaded")
                    return@launch
                }

                val uId = userId.first(); if (uId.isBlank()) return@launch
                val curr = _unitProgressMap.value[unitId] ?: NewStudentUnitProgress(userId = uId, unitId = unitId)
                val upd = curr.copy(lastPosition = if(position != null) Json.encodeToJsonElement(position) else JsonNull)
                _unitProgressMap.update { it + (unitId to upd) }; if(_unitProgress.value?.unitId == unitId) _unitProgress.value = upd
                _lastPosition.value = position
                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                try {
                    RetrofitClient.apiService.upsertNewStudentUnitProgress(url = "$url/rest/v1/NewStudentUnitProgress", apiKey = key, auth = auth, progress = upd)
                } catch (e: HttpException) {
                    val errorBody = e.response()?.errorBody()?.string()
                    Log.e("MainViewModel", "updateLastPosition failed: HTTP ${e.code()} - $errorBody")
                } catch (e: Exception) {
                    Log.e("MainViewModel", "Update last position failed", e)
                }
            } catch (e: Exception) { Log.e("MainViewModel", "updateLastPosition launch failed", e) }
        }
    }

    // --- Training logic ---
    fun startTraining(exerciseId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            _isLoading.value = true
            _trainingError.value = null
            _currentExerciseId.value = exerciseId
            _trainingPoints.value = 0
            _stationHintLevels.value = emptyMap(); _stationSkips.value = emptySet(); _stationCorrectness.value = emptyMap(); _exerciseResult.value = null; resetForNextStation()
            try {
                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                val cachedStations = _exerciseStationsCache.value[exerciseId]
                val cachedExercise = _familyExercises.value.find { it.id == exerciseId }

                val exercise = cachedExercise ?: RetrofitClient.apiService.getNewLessonSectionExercises("$url/rest/v1/NewLessonSectionExercises", key, auth, select = "*").find { it.id == exerciseId }
                _trainingExercise.value = exercise

                if (exercise?.isLeadExercise == true) {
                    _exerciseStations.value = emptyList()
                    _isLoading.value = false
                    return@launch
                }

                val stations = cachedStations
                    ?: try {
                        val response = RetrofitClient.apiService.getNewExerciseStations("$url/rest/v1/NewExerciseStations", key, auth, "eq.$exerciseId")
                        Log.d("STATIONS", "Fetched ${response.size} stations for exercise $exerciseId")
                        response.sortedBy { it.stationOrder }
                    } catch (e: HttpException) {
                        Log.e("STATIONS", "HTTP Error fetching stations: ${e.code()} - ${e.response()?.errorBody()?.string()}")
                        emptyList()
                    } catch (e: Exception) {
                        Log.e("STATIONS", "General error fetching stations", e)
                        emptyList()
                    }

                if (stations.isNotEmpty()) {
                    _exerciseStationsCache.update { it + (exerciseId to stations) }
                }
                _exerciseStations.value = stations
                _currentStationIndex.value = 0
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                val appError = com.example.utils.ErrorMapper.toAppError(e)
                _trainingError.value = com.example.utils.ErrorMessages.userMessage(appError)
            } finally { _isLoading.value = false }
        }
    }

    fun submitStationResult(unitId: String, stationOrder: Int, isCorrect: Boolean, chosenIndex: Int? = null) {
        _stationCorrectness.update { it + (stationOrder to isCorrect) }
        val hint = _stationHintLevels.value[stationOrder] ?: 0; val skip = _stationSkips.value.contains(stationOrder)
        val pts = if (stationOrder < 4) PointsCalculator.calculateStationPoints(stationOrder, isCorrect, hint, skip) else PointsCalculator.calculateStation4Points(isCorrect)
        val nextPoints = (_trainingPoints.value + pts).coerceIn(0, 25)
        _trainingPoints.value = nextPoints

        val currentExerciseId = _currentExerciseId.value
        val sectionId = _trainingExercise.value?.sectionId
        if (currentExerciseId?.isNotBlank() == true && !sectionId.isNullOrBlank()) {
            _lessonPracticePoints.update { it + (sectionId to maxOf(it[sectionId] ?: 0, nextPoints)) }
        }

        if (stationOrder == 4) calculateAndSaveFinalScore(unitId, isCorrect, chosenIndex)
        else if (_currentStationIndex.value < _exerciseStations.value.size - 1) {
            _currentStationIndex.value++; resetForNextStation()
            viewModelScope.launch {
                updateLastPosition(unitId, LastPosition("exercise", exerciseId = _currentExerciseId.value, stationOrder = _currentStationIndex.value + 1, title = _trainingExercise.value?.title))
            }
        }
    }

    fun syncPendingOps(delayMillis: Long = 0L) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                if (delayMillis > 0) delay(delayMillis)
                syncMutex.withLock {
                    val uId = userId.firstOrNull() ?: return@withLock
                    if (uId.isBlank()) return@withLock
                    val ops = pendingSyncDao.getPendingOpsForUser(uId)
                    if (ops.isEmpty()) return@withLock

                    if (com.example.BuildConfig.DEBUG) {
                        Log.d("SYNC_DEBUG", "syncPendingOps started: pending=${ops.size}")
                    }

                    val url = com.example.BuildConfig.SUPABASE_URL
                    val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                    val auth = getAuthHeader()

                    for (op in ops) {
                        if (op.attempts >= 5) {
                            pendingSyncDao.updateOpStatus(op.localId, op.attempts, "failed")
                            continue
                        }
                        try {
                            when (op.opType) {
                                "A" -> {
                                    val attempt = Json.decodeFromString<NewStudentExerciseAttempt>(op.payloadJson)
                                    try {
                                        RetrofitClient.apiService.createNewStudentExerciseAttempt("$url/rest/v1/NewStudentExerciseAttempts", key, auth, attempt)
                                        pendingSyncDao.deleteOp(op.localId)
                                        if (com.example.BuildConfig.DEBUG) {
                                            Log.d("SYNC_DEBUG", "syncOp success opType=A attempts=${op.attempts}")
                                        }
                                    } catch (e: HttpException) {
                                        if (e.code() == 409) {
                                            pendingSyncDao.deleteOp(op.localId)
                                            if (com.example.BuildConfig.DEBUG) {
                                                Log.d("SYNC_DEBUG", "syncOp success (409 conflict resolved) opType=A")
                                            }
                                        } else {
                                            throw e
                                        }
                                    }
                                }
                                "B" -> {
                                    val quizAttempt = Json.decodeFromString<NewStudentQuizAttempt>(op.payloadJson)
                                    try {
                                        RetrofitClient.apiService.createNewStudentQuizAttempt("$url/rest/v1/NewStudentQuizAttempts", key, auth, quizAttempt)
                                        pendingSyncDao.deleteOp(op.localId)
                                        if (com.example.BuildConfig.DEBUG) {
                                            Log.d("SYNC_DEBUG", "syncOp success opType=B attempts=${op.attempts}")
                                        }
                                    } catch (e: HttpException) {
                                        if (e.code() == 409) {
                                            pendingSyncDao.deleteOp(op.localId)
                                            if (com.example.BuildConfig.DEBUG) {
                                                Log.d("SYNC_DEBUG", "syncOp success (409 conflict resolved) opType=B")
                                            }
                                        } else {
                                            throw e
                                        }
                                    }
                                }
                                "C" -> {
                                    val progress = Json.decodeFromString<NewStudentUnitProgress>(op.payloadJson)
                                    RetrofitClient.apiService.upsertNewStudentUnitProgress(url = "$url/rest/v1/NewStudentUnitProgress", apiKey = key, auth = auth, progress = progress)
                                    pendingSyncDao.deleteUnitProgressOp(uId, progress.unitId ?: "")
                                    if (com.example.BuildConfig.DEBUG) {
                                        Log.d("SYNC_DEBUG", "syncOp success opType=C attempts=${op.attempts}")
                                    }
                                }
                            }
                        } catch (e: HttpException) {
                            val code = e.code()
                            if (code == 401) {
                                _isSessionExpired.value = true
                            }
                            val newAttempts = if (code in listOf(400, 403)) 5 else op.attempts + 1
                            val newStatus = if (newAttempts >= 5) "failed" else "pending"
                            pendingSyncDao.updateOpStatus(op.localId, newAttempts, newStatus)
                            if (com.example.BuildConfig.DEBUG) {
                                Log.d("SYNC_DEBUG", "syncOp failed opType=${op.opType} code=$code attempts=$newAttempts status=$newStatus")
                            }
                        } catch (e: Exception) {
                            val newAttempts = op.attempts + 1
                            val newStatus = if (newAttempts >= 5) "failed" else "pending"
                            pendingSyncDao.updateOpStatus(op.localId, newAttempts, newStatus)
                            if (com.example.BuildConfig.DEBUG) {
                                Log.d("SYNC_DEBUG", "syncOp failed opType=${op.opType} exception=${e.javaClass.simpleName} attempts=$newAttempts status=$newStatus")
                            }
                        }
                    }
                }
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.e("MainViewModel", "syncPendingOps error")
            }
        }
    }

    private fun calculateAndSaveFinalScore(unitId: String, station4Correct: Boolean, station4Idx: Int?) {
        viewModelScope.launch(Dispatchers.IO) {
            val uId = userId.first(); val exId = _currentExerciseId.value ?: return@launch
            val exercise = _trainingExercise.value ?: return@launch

            if (exercise.isLeadExercise == true) {
                Log.w("MainViewModel", "Blocked scoring attempt for lead exercise ${exercise.id}")
                return@launch
            }

            val total = _trainingPoints.value.coerceIn(0, PointsCalculator.MAX_EXERCISE_POINTS)
            val data = (1..3).map { StationAttempt(_stationHintLevels.value[it] ?: 0, _stationSkips.value.contains(it)) }
            val sectionId = exercise.sectionId
            val clientUuid = java.util.UUID.randomUUID().toString()
            val att = NewStudentExerciseAttempt(clientUuid, uId, exId, Json.encodeToJsonElement(data), total, station4Correct, station4Idx, SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US).format(Date()))

            _exerciseResult.value = att; _exerciseAttemptsMap.update { it + (exId to att) }
            if (!sectionId.isNullOrBlank()) {
                _lessonPracticePoints.update { it + (sectionId to total) }
            }
            updateLastPosition(unitId, null)

            try {
                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                RetrofitClient.apiService.createNewStudentExerciseAttempt("$url/rest/v1/NewStudentExerciseAttempts", key, auth, att)
                if (unitId.isNotBlank()) {
                    refreshUnitProgressFromPersistentSources(unitId)

                    val concept = exercise.primaryConcept
                    if (!concept.isNullOrBlank()) {
                        val sourceType = if (exercise.familyId != null) "unit_family_exercise" else "section_practice"
                        updateSkillPerformance(unitId = unitId, conceptText = concept, sourceType = sourceType, wasWeak = total < 15)
                    }
                }
            } catch (e: Exception) {
                val code = (e as? HttpException)?.code()
                if (code == 409) {
                    // Success
                } else {
                    if (code == 401) _isSessionExpired.value = true
                    pendingSyncDao.insertOp(PendingSyncEntity(userId = uId, opType = "A", payloadJson = Json.encodeToString(att), clientUuid = clientUuid))
                }
            }
            syncPendingOps()
        }
    }

    fun submitQuizAttempt(quizId: String, questionResults: List<Pair<NewUnitQuizQuestion, Boolean>>, unitId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            val correctCount = questionResults.count { it.second }
            val scorePercentage = (correctCount * 100) / questionResults.size
            val clientUuid = java.util.UUID.randomUUID().toString()
            val uId = userId.first()
            val quizAttempt = NewStudentQuizAttempt(clientUuid, uId, quizId, scorePercentage, correctCount, SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US).format(Date()))

            try {
                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                RetrofitClient.apiService.createNewStudentQuizAttempt(
                    "$url/rest/v1/NewStudentQuizAttempts",
                    key,
                    auth,
                    quizAttempt
                )
            } catch (e: Exception) {
                val code = (e as? HttpException)?.code()
                if (code == 401) _isSessionExpired.value = true
                if (code != 409) {
                    pendingSyncDao.insertOp(PendingSyncEntity(userId = uId, opType = "B", payloadJson = Json.encodeToString(quizAttempt), clientUuid = clientUuid))
                }
            }

            questionResults.forEach { (question, wasCorrect) ->
                val concept = question.topic
                if (!concept.isNullOrBlank()) {
                    updateSkillPerformance(unitId, concept, "quiz_question", wasWeak = !wasCorrect)
                }
            }

            if (unitId.isNotBlank()) {
                refreshUnitProgressFromPersistentSources(unitId)
                updateLastPosition(unitId, null)
            }
            syncPendingOps()
        }
    }

    suspend fun refreshUnitProgressFromPersistentSources(unitId: String) {
        Log.d("UNIT_DEBUG", "refreshUnitProgressFromPersistentSources -> unit_id: '$unitId'")

        if (!_newUnits.value.any { it.id == unitId }) {
            Log.e("UNIT_DEBUG", "Aborting refresh: unit_id '$unitId' invalid or not loaded")
            return
        }

        val uId = userId.first()
        if (uId.isBlank()) return

        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()

        val current = try {
            RetrofitClient.apiService.getNewStudentUnitProgress("$url/rest/v1/NewStudentUnitProgress", key, auth, "eq.$uId", "eq.$unitId").firstOrNull()
        } catch (e: Exception) {
            null
        } ?: NewStudentUnitProgress(userId = uId, unitId = unitId)

        // Recompute all points using the unified breakdown logic
        val breakdown = computeUnitPointsBreakdown(unitId)

        val theoryIds = _unitTheorySectionIdsMap.value[unitId].orEmpty()
        val lessonPoints = (current.completedSectionIds ?: emptyList())
            .count { it in theoryIds } * PointsCalculator.THEORY_LESSON_POINTS

        val totalPoints = lessonPoints + breakdown.exercisePoints + breakdown.familyBonusPoints + breakdown.quizPoints

        val recomputed = current.copy(
            trainerPoints = totalPoints,
            lastActive = SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US).format(Date())
        )

        _unitProgressMap.update { it + (unitId to recomputed) }
        if (unit.first() == _newUnits.value.find { it.id == unitId }?.name) {
             _unitProgress.value = recomputed
        }
        try {
            computeUnitPointsSummary(unitId, recomputed)
        } catch (e: Exception) {
            Log.e("MainViewModel", "Failed to calculate unit progress summary for $unitId", e)
        }

        try {
            RetrofitClient.apiService.upsertNewStudentUnitProgress(
                url = "$url/rest/v1/NewStudentUnitProgress",
                apiKey = key,
                auth = auth,
                progress = recomputed
            )
            Log.d("UNIT_DEBUG", "Successfully recomputed and saved trainerPoints=$totalPoints for unit $unitId")
        } catch (e: HttpException) {
            val errorBody = e.response()?.errorBody()?.string()
            Log.e("MainViewModel", "refreshUnitProgressFromPersistentSources failed: HTTP ${e.code()} - $errorBody")
        } catch (e: Exception) {
            Log.e("MainViewModel", "Recompute persisted progress failed", e)
        }
    }

    private suspend fun computeUnitPointsSummary(
        unitId: String,
        progress: NewStudentUnitProgress? = _unitProgressMap.value[unitId]
    ) {
        val activeProgress = progress ?: return
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        val unitSections = RetrofitClient.apiService.getNewLessonSections(
            "$url/rest/v1/NewLessonSections", key, auth, unitId = "eq.$unitId"
        ).filter { isLessonListSection(it) }
        val attempts = RetrofitClient.apiService.getNewStudentExerciseAttempts(
            "$url/rest/v1/NewStudentExerciseAttempts", key, auth,
            userId = "eq.${activeProgress.userId ?: userId.first()}"
        ).filter { it.completedAt != null }
        val completionCounts = calculateUnitProgressCounts(
            listOf(unitId),
            unitSections,
            attempts,
            mapOf(unitId to activeProgress.completedSectionIds.orEmpty())
        )[unitId]
            ?: UnitProgressCounts()
        val lessonPoints = completionCounts.completedLessons * PointsCalculator.THEORY_LESSON_POINTS
        val breakdown = computeUnitPointsBreakdown(unitId)
        val totalPoints = lessonPoints + breakdown.exercisePoints + breakdown.familyBonusPoints + breakdown.quizPoints

        _unitPointsSummaryMap.update {
            it + (unitId to UnitPointsSummary(
                lessonPoints = lessonPoints,
                exercisePoints = breakdown.exercisePoints,
                familyBonusPoints = breakdown.familyBonusPoints,
                quizPoints = breakdown.quizPoints,
                totalPoints = totalPoints,
                completedLessons = completionCounts.completedLessons,
                totalLessons = completionCounts.totalLessons,
                completedPractice = completionCounts.completedPractice,
                totalPractice = completionCounts.totalPractice
            ))
        }
    }

    private suspend fun calculateUnitProgressCounts(
        unitIds: List<String>,
        sections: List<NewLessonSection>,
        attempts: List<NewStudentExerciseAttempt>,
        completedSectionIdsByUnit: Map<String, Collection<String>>
    ): Map<String, UnitProgressCounts> {
        if (unitIds.isEmpty()) return emptyMap()

        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        val unitFilter = "in.(${unitIds.joinToString(",")})"
        val practiceSections = sections.filter { isLessonListSection(it) && it.isPracticeOnly }
        val practiceSectionIds = practiceSections.map { it.id }.toSet()
        val families = RetrofitClient.apiService.getNewExerciseFamilies(
            "$url/rest/v1/NewExerciseFamilies", key, auth, unitId = unitFilter
        )
        val familyIds = families.map { it.id }.toSet()

        val sectionExercises = if (practiceSectionIds.isEmpty()) emptyList() else {
            RetrofitClient.apiService.getNewLessonSectionExercises(
                "$url/rest/v1/NewLessonSectionExercises", key, auth,
                sectionId = "in.(${practiceSectionIds.joinToString(",")})"
            ).filter { it.isLeadExercise != true }
        }
        val familyLeadExerciseIds = families.mapNotNull { it.lead_exercise_id }.toSet()
        val familyExercises = if (familyIds.isEmpty()) emptyList() else {
            RetrofitClient.apiService.getNewLessonSectionExercises(
                "$url/rest/v1/NewLessonSectionExercises", key, auth,
                familyId = "in.(${familyIds.joinToString(",")})"
            ).filter { it.isLeadExercise != true && it.id !in familyLeadExerciseIds }
        }

        val sectionToUnit = practiceSections.associate { it.id to it.unitId }
        val familyToUnit = families.associate { it.id to it.unit_id.orEmpty() }
        val exerciseIdsByUnit = unitIds.associateWith { mutableSetOf<String>() }
        sectionExercises.forEach { exercise ->
            val exerciseUnitId = sectionToUnit[exercise.sectionId]
            if (exerciseUnitId != null) exerciseIdsByUnit[exerciseUnitId]?.add(exercise.id)
        }
        familyExercises.forEach { exercise ->
            val exerciseUnitId = familyToUnit[exercise.familyId]
            if (exerciseUnitId != null) exerciseIdsByUnit[exerciseUnitId]?.add(exercise.id)
        }

        val allExerciseIds = exerciseIdsByUnit.values.flatten().toSet()
        val stations = if (allExerciseIds.isEmpty()) emptyList() else {
            RetrofitClient.apiService.getNewExerciseStations(
                "$url/rest/v1/NewExerciseStations", key, auth,
                exerciseIdFilter = "in.(${allExerciseIds.joinToString(",")})"
            )
        }
        val stationCountsByExercise = stations.groupingBy { it.exerciseId }.eachCount()
        val completedExerciseIds = attempts.asSequence()
            .filter { it.completedAt != null }
            .mapNotNull { it.exerciseId }
            .toSet()

        return unitIds.associateWith { unitId ->
            val theoryIds = sections.asSequence()
                .filter { it.unitId == unitId && isLessonListSection(it) && !it.isPracticeOnly }
                .map { it.id }
                .toSet()
            val exerciseIds = exerciseIdsByUnit[unitId].orEmpty()
            UnitProgressCalculator.calculate(
                theorySectionIds = theoryIds,
                completedSectionIds = completedSectionIdsByUnit[unitId].orEmpty(),
                stationCountsByExercise = stationCountsByExercise.filterKeys { it in exerciseIds },
                completedExerciseIds = completedExerciseIds
            )
        }
    }

    private suspend fun computeUnitPointsBreakdown(unitId: String): UnitPointsBreakdown {
        val uId = userId.first()
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()

        // 1. Get all relevant exercises for this unit, excluding lead exercises
        val unitLessons = try {
            RetrofitClient.apiService.getNewLessonSections("$url/rest/v1/NewLessonSections", key, auth, unitId = "eq.$unitId")
        } catch (e: Exception) { emptyList() }

        val sectionExerciseIds = mutableSetOf<String>()
        unitLessons.forEach { section ->
            val exercises = try {
                RetrofitClient.apiService.getNewLessonSectionExercises("$url/rest/v1/NewLessonSectionExercises", key, auth, sectionId = "eq.${section.id}")
            } catch (e: Exception) { emptyList() }
            sectionExerciseIds.addAll(exercises.filter { it.isLeadExercise != true }.mapNotNull { it.id })
        }

        val families = try {
            RetrofitClient.apiService.getNewExerciseFamilies("$url/rest/v1/NewExerciseFamilies", key, auth, unitId = "eq.$unitId")
        } catch (e: Exception) { emptyList() }

        val familyExerciseIds = families.flatMap { fam ->
            try {
                RetrofitClient.apiService.getNewLessonSectionExercises("$url/rest/v1/NewLessonSectionExercises", key, auth, familyId = "eq.${fam.id}")
                    .filter { it.id != fam.lead_exercise_id && it.isLeadExercise != true }
            } catch (e: Exception) { emptyList() }.mapNotNull { it.id }
        }.toSet()

        val allUnitExerciseIds = sectionExerciseIds + familyExerciseIds

        // 2. Fetch all attempts once, filtering for completed only
        val allAttempts = try {
            RetrofitClient.apiService.getNewStudentExerciseAttempts("$url/rest/v1/NewStudentExerciseAttempts", key, auth, userId = "eq.$uId")
                .filter { it.completedAt != null }
        } catch (e: Exception) { emptyList() }

        // 3. Calculate Practice Points (Sum of points from the FIRST attempt of each exercise)
        var exercisePointsTotal = 0
        allUnitExerciseIds.forEach { exId ->
            val firstAttempt = allAttempts.filter { it.exerciseId == exId }.minByOrNull { it.completedAt!! }
            exercisePointsTotal += firstAttempt?.totalPointsAwarded ?: 0
        }

        // 4. Calculate Family Bonuses
        var familyBonusTotal = 0
        for (family in families) {
            val familyExs = try {
                RetrofitClient.apiService.getNewLessonSectionExercises("$url/rest/v1/NewLessonSectionExercises", key, auth, familyId = "eq.${family.id}")
                    .filter { it.id != family.lead_exercise_id && it.isLeadExercise != true }
            } catch (e: Exception) { emptyList() }

            if (familyExs.isEmpty()) continue

            val firstAttemptsInFamily = familyExs.mapNotNull { ex ->
                allAttempts.filter { it.exerciseId == ex.id }.minByOrNull { it.completedAt!! }
            }

            if (firstAttemptsInFamily.size == familyExs.size) {
                familyBonusTotal += PointsCalculator.FAMILY_COMPLETION_BONUS
                val average = firstAttemptsInFamily.map { it.totalPointsAwarded ?: 0 }.average()
                if (average >= 22.0) familyBonusTotal += PointsCalculator.FAMILY_EXCELLENCE_BONUS
            }
        }

        // 5. Calculate Quiz Points
        val unitQuizzes = try {
            RetrofitClient.apiService.getNewUnitQuizzes("$url/rest/v1/NewUnitQuizzes", key, auth, unitId = "eq.$unitId")
        } catch (e: Exception) { emptyList() }

        val quizAttempts = try {
            RetrofitClient.apiService.getNewStudentQuizAttempts("$url/rest/v1/NewStudentQuizAttempts", key, auth, userId = "eq.$uId")
                .filter { it.attemptedAt != null }
        } catch (e: Exception) { emptyList() }

        var quizPointsTotal = 0
        unitQuizzes.forEach { quiz ->
            val firstAttempt = quizAttempts.filter { it.quizId == quiz.id }.minByOrNull { it.attemptedAt!! }
            if (firstAttempt != null) {
                val correctCount = firstAttempt.correctCount ?: (firstAttempt.score / 100.0 * quiz.total_questions).roundToInt()
                quizPointsTotal += correctCount * PointsCalculator.QUIZ_POINTS_PER_CORRECT
            }
        }

        return UnitPointsBreakdown(
            exercisePoints = exercisePointsTotal,
            familyBonusPoints = familyBonusTotal,
            quizPoints = quizPointsTotal
        )
    }

    private val _usersNamesMap = MutableStateFlow<Map<String, String>>(emptyMap())
    val usersNamesMap: StateFlow<Map<String, String>> = _usersNamesMap.asStateFlow()

    private suspend fun fetchForumAuthorProfilesByIds(userIds: List<String>): Map<String, ForumAuthor> {
        val uniqueIds = userIds.filter { !it.isBlank() }.distinct()
        if (uniqueIds.isEmpty()) return emptyMap()

        val supabaseUrl = com.example.BuildConfig.SUPABASE_URL
        val supabaseKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY

        return try {
            RetrofitClient.apiService.getForumAuthorProfiles(
                url = "$supabaseUrl/rest/v1/forum_author_profiles",
                apiKey = supabaseKey,
                auth = getAuthHeader(),
                idsFilter = "in.(${uniqueIds.joinToString(",")})",
                select = "id,name,role"
            ).filter { !it.id.isNullOrBlank() }
                .associateBy { it.id!! }
        } catch (e: Exception) {
            Log.e("FORUM_DEBUG", "Failed to fetch author profiles via forum_author_profiles: ${e.message}")
            emptyMap()
        }
    }

    fun fetchUserNamesForIds(userIds: List<String>) {
        val missingIds = userIds.filter { !it.isBlank() && !_usersNamesMap.value.containsKey(it) }.distinct()
        if (missingIds.isEmpty()) return

        viewModelScope.launch(Dispatchers.IO) {
            val supabaseUrl = com.example.BuildConfig.SUPABASE_URL
            val supabaseKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            try {
                val idsFilter = "in.(${missingIds.joinToString(",")})"
                val userRows = RetrofitClient.apiService.getUsers(
                    url = "$supabaseUrl/rest/v1/users",
                    apiKey = supabaseKey,
                    auth = getAuthHeader(),
                    select = "*",
                    idFilter = idsFilter
                )

                val newMap = mutableMapOf<String, String>()
                userRows.forEach { row ->
                    val id = row["id"]?.jsonPrimitive?.contentOrNull ?: return@forEach
                    val name = row["name"]?.jsonPrimitive?.contentOrNull
                    val email = row["email"]?.jsonPrimitive?.contentOrNull
                    val role = row["role"]?.jsonPrimitive?.contentOrNull

                    val displayName = when {
                        role == "admin" || name == "المدير" -> "المدير"
                        role == "teacher" -> if (!name.isNullOrBlank()) "المعلم $name" else "المعلم"
                        !name.isNullOrBlank() -> name
                        !email.isNullOrBlank() -> email.substringBefore("@")
                        else -> "طالب"
                    }
                    newMap[id] = displayName
                }

                if (newMap.isNotEmpty()) {
                    _usersNamesMap.update { it + newMap }
                }
            } catch (e: retrofit2.HttpException) {
                val errorBody = try { e.response()?.errorBody()?.string() } catch (ex: Exception) { null }
                Log.e("FORUM_DEBUG", "fetchUserNamesForIds HTTP ${e.code()} FULL BODY: $errorBody")
                // fallback: if the batch lookup fails, retry one-by-one to reduce the chance of empty names under weak network
                for (userId in missingIds) {
                    try {
                        val rows = RetrofitClient.apiService.getUsers(
                            url = "$supabaseUrl/rest/v1/users",
                            apiKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY,
                            auth = getAuthHeader(),
                            select = "*",
                            idFilter = "eq.$userId"
                        )
                        val row = rows.firstOrNull() ?: continue
                        val id = row["id"]?.jsonPrimitive?.contentOrNull ?: continue
                        val name = row["name"]?.jsonPrimitive?.contentOrNull
                        val email = row["email"]?.jsonPrimitive?.contentOrNull
                        val role = row["role"]?.jsonPrimitive?.contentOrNull
                        val displayName = when {
                            role == "admin" || name == "المدير" -> "المدير"
                            role == "teacher" -> if (!name.isNullOrBlank()) "المعلم $name" else "المعلم"
                            !name.isNullOrBlank() -> name
                            !email.isNullOrBlank() -> email.substringBefore("@")
                            else -> "طالب"
                        }
                        _usersNamesMap.update { it + (id to displayName) }
                    } catch (singleEx: Exception) {
                        Log.e("FORUM_DEBUG", "single-user fallback failed for $userId: ${singleEx.message}")
                    }
                }
            } catch (e: Exception) {
                Log.e("FORUM_DEBUG", "fetchUserNamesForIds failed: ${e.message}")
            }
        }
    }

    fun getResolvedUserName(userId: String?, fallbackName: String?): String {
        if (userId.isNullOrBlank()) {
            return if (!fallbackName.isNullOrBlank() && fallbackName != "طالب البكالوريا") fallbackName else "طالب"
        }
        val mappedName = _usersNamesMap.value[userId]
        if (!mappedName.isNullOrBlank()) return mappedName

        if (!fallbackName.isNullOrBlank() && fallbackName != "طالب البكالوريا") return fallbackName

        return "طالب"
    }

    // --- Forum ---
    fun loadForumParticipationStatus() {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val uId = userId.first()
                if (uId.isBlank()) {
                    _forumBanned.value = false
                    return@launch
                }
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val user = RetrofitClient.apiService.getUsers(
                    "$url/rest/v1/users", key, getAuthHeader(), select = "*", idFilter = "eq.$uId"
                ).firstOrNull()
                _forumBanned.value = user?.get("forum_banned")?.jsonPrimitive?.booleanOrNull == true
                if (_forumBanned.value) {
                    _forumMessage.value = "تم تقييد مشاركتك في المنتدى"
                } else if (_forumMessage.value == "تم تقييد مشاركتك في المنتدى") {
                    _forumMessage.value = null
                }
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.e("FORUM", "Could not load current user's forum participation status", e)
            }
        }
    }

    fun loadForumPosts(subjectId: String? = null, unitId: String? = null) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val supabaseUrl = com.example.BuildConfig.SUPABASE_URL
                val supabaseKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val posts = RetrofitClient.apiService.getForumPosts(
                    "$supabaseUrl/rest/v1/forum_posts", supabaseKey, getAuthHeader(),
                    subjectId = subjectId?.let { "eq.$it" }, unitId = unitId?.let { "eq.$it" }
                )

                val authorProfiles = fetchForumAuthorProfilesByIds(posts.mapNotNull { it.user_id })
                val authorNameMap = authorProfiles.mapValues { (_, author) -> author.resolveDisplayName() }
                if (authorNameMap.isNotEmpty()) {
                    _usersNamesMap.update { it + authorNameMap }
                }

                _forumPosts.value = posts.map { post ->
                    val resolvedAuthor = authorProfiles[post.user_id] ?: post.author
                    post.copy(author = resolvedAuthor)
                }.filterNot { it.is_hidden == true }

                fetchUserNamesForIds(posts.mapNotNull { it.user_id })
                syncLikedPostIds(_forumPosts.value)
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: retrofit2.HttpException) {
                Log.e("FORUM_DEBUG", "HTTP ${e.code()} loading posts: ${e.response()?.errorBody()?.string()}")
                _forumPosts.value = emptyList()
            } catch (e: Exception) {
                Log.e("FORUM_DEBUG", "loadForumPosts failed: ${e.message}")
                _forumPosts.value = emptyList()
            }
        }
    }

    fun selectPost(p: ForumPost) {
        if (_forumMessage.value == "الموضوع مغلق للردود") _forumMessage.value = null
        _selectedPost.value = p
        loadReplies(p.id)
    }

    fun loadReplies(postId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val supabaseUrl = com.example.BuildConfig.SUPABASE_URL
                val supabaseKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val replies = RetrofitClient.apiService.getForumReplies(
                    "$supabaseUrl/rest/v1/forum_replies", supabaseKey, getAuthHeader(),
                    postId = "eq.$postId"
                )

                val authorProfiles = fetchForumAuthorProfilesByIds(replies.mapNotNull { it.user_id })
                val authorNameMap = authorProfiles.mapValues { (_, author) -> author.resolveDisplayName() }
                if (authorNameMap.isNotEmpty()) {
                    _usersNamesMap.update { it + authorNameMap }
                }

                _currentReplies.value = replies.map { reply ->
                    val resolvedAuthor = authorProfiles[reply.user_id] ?: reply.author
                    reply.copy(author = resolvedAuthor)
                }

                fetchUserNamesForIds(replies.mapNotNull { it.user_id })
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: retrofit2.HttpException) {
                Log.e("FORUM_DEBUG", "HTTP ${e.code()} loading replies: ${e.response()?.errorBody()?.string()}")
                _currentReplies.value = emptyList()
            } catch (e: Exception) {
                Log.e("FORUM_DEBUG", "loadReplies failed: ${e.message}")
                _currentReplies.value = emptyList()
            }
        }
    }
    fun likePost(id: String) { _forumPosts.update { list -> list.map { if (it.id == id) it.copy(likes_count = it.likes_count + 1) else it } } }

    private val forumStopWords = setOf("كيف", "ما", "هل", "أريد", "اريد", "من", "في", "على", "سؤال", "استفسار", "حول", "عن")

    private fun extractForumSearchKeywords(text: String): List<String> {
        return text.replace(Regex("[^\\p{L}\\p{Nd}\\s]"), "").trim()
            .split("\\s+".toRegex())
            .filter { it.length >= 3 && it !in forumStopWords }
            .distinct()
            .take(3)
    }

    suspend fun findSimilarForumPosts(title: String, content: String, subjectId: String, unitId: String?): List<ForumPost> {
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY

        val recentPosts = try {
            if (!unitId.isNullOrBlank()) {
                Log.d("FORUM_DEBUG", "Duplicate check scope: unit=$unitId")
                RetrofitClient.apiService.searchForumPostsByKeywords(
                    "$url/rest/v1/forum_posts", key, getAuthHeader(), unitId = "eq.$unitId"
                )
            } else {
                Log.d("FORUM_DEBUG", "Duplicate check scope: no unit specified, widening to subject=$subjectId")
                RetrofitClient.apiService.searchForumPostsBySubject(
                    "$url/rest/v1/forum_posts", key, getAuthHeader(), subjectId = "eq.$subjectId"
                )
            }
        } catch (e: Exception) {
            Log.e("FORUM_DEBUG", "Failed to fetch recent posts for duplicate check: ${e.message}")
            emptyList()
        }

        if (recentPosts.isEmpty()) {
            Log.d("FORUM_DEBUG", "No existing posts found in scope, skipping duplicate check")
            return emptyList()
        }

        val agentResult = try {
            checkPostSemanticDuplicate(title, content, recentPosts)
        } catch (e: Exception) {
            Log.e("FORUM_DEBUG", "checkPostSemanticDuplicate threw unexpectedly: ${e.message}")
            null
        }

        if (agentResult != null && agentResult.isDuplicate && agentResult.confidence in listOf("high", "medium")) {
            val matched = recentPosts.firstOrNull { it.id == agentResult.matchedPostId }
            if (matched != null) {
                Log.d("FORUM_DEBUG", "Agent layer found duplicate: ${matched.title}")
                return listOf(matched)
            }
        }

        if (agentResult == null || !agentResult.isDuplicate) {
            val keywords = extractForumSearchKeywords(title)
            if (keywords.isNotEmpty()) {
                val keywordMatches = recentPosts.filter { post ->
                    keywords.any { kw -> post.title.contains(kw, ignoreCase = true) || post.content.contains(kw, ignoreCase = true) }
                }.take(3)
                if (keywordMatches.isNotEmpty()) {
                    Log.d("FORUM_DEBUG", "Keyword fallback layer found ${keywordMatches.size} matches")
                    return keywordMatches
                }
            }
        }

        Log.d("FORUM_DEBUG", "No duplicates found in either layer")
        return emptyList()
    }

    private suspend fun checkPostSemanticDuplicate(
        newTitle: String,
        newContent: String,
        existingPosts: List<ForumPost>
    ): DuplicatePostCheck? {
        if (existingPosts.isEmpty()) return null
        val apiKey = geminiApiKey.first().replace("\"", "").replace("'", "").trim()
        if (apiKey.isBlank()) return null

        val postsListText = existingPosts.mapIndexed { idx, p ->
            "$idx) [id=${p.id}] العنوان: ${p.title} | النص: ${p.content.take(150)}"
        }.joinToString("\n")

        val prompt = """
مهمتك الوحيدة: تحديد هل السؤال الجديد أدناه يطابق دلالياً (بنفس المعنى والمقصد، حتى لو اختلفت الصياغة أو الكلمات) أياً من الأسئلة المنشورة سابقاً في نفس الوحدة الدراسية. أعد JSON فقط بلا أي نص إضافي، بلا Markdown.

الصيغة المطلوبة حرفياً:
{"is_duplicate": true أو false, "matched_post_id": "المعرف id الدقيق من القائمة أدناه إن وُجد تطابق أو null", "confidence": "high" أو "medium" أو "low"}

اعتبره تطابقاً (is_duplicate=true) فقط إن كان السؤال الجديد يطلب فعلياً نفس المعلومة أو الحل بنفس الجوهر (وليس فقط يشترك بموضوع عام واسع). مثال: "كيف ندرس اطراد متتالية" و"بكم طريقة يمكن دراسة اطراد متتالية" نفس السؤال جوهرياً رغم اختلاف الصياغة تماماً = تطابق. أما سؤالان مختلفان عن نفس الوحدة لكن بمقصد مختلف فليسا تطابقاً.

[الأسئلة المنشورة سابقاً في هذه الوحدة]:
$postsListText

[السؤال الجديد]:
العنوان: $newTitle
النص: $newContent

أعد الـ JSON الآن مباشرة:
        """.trimIndent()

        val request = GeminiRequest(contents = listOf(GeminiContent(role = "user", parts = listOf(GeminiPart(text = prompt)))))
        val fastModels = listOf("gemini-3.5-flash-lite", "gemini-3.8-flash")

        for (modelName in fastModels) {
            try {
                val url = "https://generativelanguage.googleapis.com/v1beta/models/$modelName:generateContent?key=$apiKey"
                val response = aiCall { RetrofitClient.apiService.generateGeminiContent(url, request) }
                var text = response.candidates?.firstOrNull()?.content?.parts?.firstOrNull()?.text ?: continue
                text = text.trim().removePrefix("```json").removePrefix("```").removeSuffix("```").trim()
                val result = kotlinx.serialization.json.Json { ignoreUnknownKeys = true }.decodeFromString<DuplicatePostCheck>(text)
                Log.d("FORUM_DEBUG", "Agent duplicate check via $modelName: $result")
                return result
            } catch (e: Throwable) {
                if (e is kotlinx.coroutines.CancellationException) throw e
                Log.w("FORUM_DEBUG", "Duplicate check attempt with $modelName failed: ${e.message}")
            }
        }
        Log.w("FORUM_DEBUG", "Agent duplicate check failed entirely, will fall back to keyword layer")
        return null
    }

    fun verifyForumReply(replyId: String, postTitle: String, postContent: String, replyContent: String) {
        viewModelScope.launch(Dispatchers.IO + kotlinx.coroutines.CoroutineExceptionHandler { _, error ->
            Log.e("FORUM", "Reply verification failed", error)
        }) {
            Log.d("FORUM_DEBUG", "verifyForumReply ENTER: replyId=$replyId")
            val apiKey = geminiApiKey.first().replace("\"", "").replace("'", "").trim()
            if (apiKey.isBlank()) {
                Log.w("FORUM_DEBUG", "No Gemini key, skipping verification")
                return@launch
            }

            val curriculumContext = fetchCurriculumContext(
                query = "$postTitle $postContent",
                subject = subject.first(),
                grade = grade.first()
            )

            if (curriculumContext.isBlank()) {
                Log.d("FORUM_DEBUG", "No curriculum context found, marking as insufficient_context")
                try {
                    val url = com.example.BuildConfig.SUPABASE_URL
                    val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                    val payload = ReplyVerificationPatch(
                        verification_status = "insufficient_context",
                        verification_note = null
                    )
                    RetrofitClient.apiService.updateReplyVerification(
                        "$url/rest/v1/forum_replies?id=eq.$replyId", key, getAuthHeader(),
                        payload = payload
                    )
                } catch (e: Exception) { Log.e("FORUM_DEBUG", "Failed to save insufficient_context status: ${e.message}") }
                return@launch
            }

            val prompt = """
مهمتك الوحيدة: تقييم دقة إجابة طالب على سؤال طرحه زميله في منتدى دراسي، اعتماداً حصرياً على السياق المنهجي أدناه. لا تُجب عن السؤال من جديد، فقط قيّم الإجابة الموجودة.

أعد JSON فقط بلا أي نص إضافي، بلا Markdown:
{"status": "verified" أو "needs_review", "note": "تصويب مختصر إن كانت needs_review، أو null إن كانت verified"}

[السؤال الأصلي]: $postTitle - $postContent
[إجابة الطالب المطلوب تقييمها]: $replyContent
[السياق المنهجي المرجعي]: $curriculumContext

قيّمها "verified" فقط إن كانت متوافقة جوهرياً مع المنهج (لا يلزم تطابق حرفي، المعنى والصحة العلمية هما المعيار). قيّمها "needs_review" إن كان فيها خطأ أو نقص جوهري، مع تصويب مختصر لطيف لا يُحبط الطالب (ابدأ بإيجابية في الصياغة).

أعد الـ JSON الآن:
            """.trimIndent()

            val reply = try {
                callGeminiForChat(systemPrompt = prompt, userVisibleText = "قيّم الآن", imageBitmap = null, chatHistory = emptyList())
            } catch (e: Throwable) {
                if (e is kotlinx.coroutines.CancellationException) throw e
                Log.e("FORUM_DEBUG", "verifyForumReply gemini failed: ${e.message}")
                return@launch
            }
            try {
                val cleaned = reply.trim().removePrefix("```json").removePrefix("```").removeSuffix("```").trim()
                val result = kotlinx.serialization.json.Json { ignoreUnknownKeys = true }.decodeFromString<ReplyVerificationResult>(cleaned)
                Log.d("FORUM_DEBUG", "Verification result: $result")

                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val safeNote = result.note?.ifBlank { null }
                val payload = ReplyVerificationPatch(
                    verification_status = result.status,
                    verification_note = safeNote
                )
                RetrofitClient.apiService.updateReplyVerification(
                    "$url/rest/v1/forum_replies?id=eq.$replyId", key, getAuthHeader(),
                    payload = payload
                )

                if (result.status == "verified") {
                    val replyAuthorId = _currentReplies.value.firstOrNull { it.id == replyId }?.user_id
                    if (!replyAuthorId.isNullOrBlank()) {
                        val currentPoints = try {
                            RetrofitClient.apiService.getUserHelperPoints("$url/rest/v1/users", key, getAuthHeader(), userId = "eq.$replyAuthorId")
                                .firstOrNull()?.get("helper_points") ?: 0
                        } catch (e: Exception) { 0 }
                        RetrofitClient.apiService.incrementHelperPoints(
                            "$url/rest/v1/users?id=eq.$replyAuthorId", key, getAuthHeader(),
                            updates = mapOf("helper_points" to (currentPoints + 2))
                        )
                        Log.d("FORUM_DEBUG", "Awarded 2 helper points to user $replyAuthorId")
                    }
                }

                _currentReplies.update { list ->
                    list.map { if (it.id == replyId) it.copy(verification_status = result.status, verification_note = result.note) else it }
                }
            } catch (e: Exception) {
                Log.e("FORUM_DEBUG", "Failed to parse/save verification result: ${e.message}")
            }
        }
    }

    fun reportForumItem(targetType: String, targetId: String, reason: String) {
        Log.d("FORUM_DEBUG", "reportForumItem ENTER: type=$targetType id=$targetId reason=$reason")
        viewModelScope.launch(Dispatchers.IO + kotlinx.coroutines.CoroutineExceptionHandler { _, error ->
            Log.e("FORUM", "Forum report failed", error)
        }) {
            val uId = userId.first()
            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            try {
                RetrofitClient.apiService.createForumReport(
                    "$url/rest/v1/forum_reports", key, getAuthHeader(),
                    report = ForumReport(reporter_user_id = uId, target_type = targetType, target_id = targetId, reason = reason)
                )
                Log.d("FORUM_DEBUG", "Report row inserted successfully")
                val tableName = if (targetType == "post") "forum_posts" else "forum_replies"
                RetrofitClient.apiService.markForumItemReported(
                    "$url/rest/v1/$tableName?id=eq.$targetId", key, getAuthHeader(),
                    updates = mapOf("is_reported" to true)
                )
                Log.d("FORUM_DEBUG", "is_reported flag updated successfully")
            } catch (e: retrofit2.HttpException) {
                Log.e("FORUM_DEBUG", "HTTP ${e.code()} in reportForumItem: ${e.response()?.errorBody()?.string()}")
            } catch (e: Exception) {
                Log.e("FORUM_DEBUG", "reportForumItem exception: ${e.message}", e)
            }
        }
    }

    private val _forumReports = MutableStateFlow<List<ForumReport>>(emptyList())
    val forumReports: StateFlow<List<ForumReport>> = _forumReports.asStateFlow()

    fun loadForumReports() {
        if (!com.example.FEATURES.adminPanel) return
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                _forumReports.value = RetrofitClient.apiService.getForumReports("$url/rest/v1/forum_reports", key, getAuthHeader())
            } catch (e: Exception) {
                Log.e("FORUM_DEBUG", "loadForumReports failed: ${e.message}")
            }
        }
    }

    fun resolveForumReport(reportId: String, targetType: String, targetId: String, deleteContent: Boolean) {
        if (!com.example.FEATURES.adminPanel) return
        viewModelScope.launch(Dispatchers.IO) {
            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            try {
                if (deleteContent) {
                    val tableName = if (targetType == "post") "forum_posts" else "forum_replies"
                    RetrofitClient.apiService.deleteForumItem("$url/rest/v1/$tableName?id=eq.$targetId", key, getAuthHeader())
                }
                RetrofitClient.apiService.deleteForumReport("$url/rest/v1/forum_reports?id=eq.$reportId", key, getAuthHeader())
                loadForumReports()
            } catch (e: Exception) {
                Log.e("FORUM_DEBUG", "resolveForumReport failed: ${e.message}")
            }
        }
    }

    // --- Helpers ---
    fun onSelectChoice(i: Int) { if (!_isAnswerSubmitted.value && !_isCurrentStationSkipped.value) _selectedChoiceIndex.value = i }
    fun onConfirmAnswer(c: Boolean) { if (_selectedChoiceIndex.value != null) _isAnswerSubmitted.value = true }
    fun onSkipStation(unitId: String, s: Int) { _isCurrentStationSkipped.value = true; _isAnswerSubmitted.value = true; skipStation(s); submitStationResult(unitId, s, false, null) }
    fun resetForNextStation() { _selectedChoiceIndex.value = null; _isAnswerSubmitted.value = false; _isCurrentStationSkipped.value = false }
    fun requestHint(s: Int) { val c = _stationHintLevels.value[s] ?: 0; if (c < 2) _stationHintLevels.update { it + (s to c + 1) } }
    fun skipStation(s: Int) { _stationSkips.update { it + s } }
    fun getHintLevel(s: Int): Int = _stationHintLevels.value[s] ?: 0
    fun isStationSkipped(s: Int): Boolean = _stationSkips.value.contains(s)

    fun fetchQuizQuestions(quizId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            _isLoading.value = true
            _quizError.value = null
            try {
                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                _quizQuestions.value = RetrofitClient.apiService.getNewUnitQuizQuestions("$url/rest/v1/NewUnitQuizQuestions", key, auth, quizId = "eq.$quizId")
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                val appError = com.example.utils.ErrorMapper.toAppError(e)
                _quizError.value = com.example.utils.ErrorMessages.userMessage(appError)
            } finally { _isLoading.value = false }
        }
    }

    fun fetchFamilyExercises(familyId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            _isLoading.value = true
            _familyError.value = null
            try {
                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                val exercises = RetrofitClient.apiService.getNewLessonSectionExercises("$url/rest/v1/NewLessonSectionExercises", key, auth, familyId = "eq.$familyId")
                    .sortedBy { it.orderIndex }
                _familyExercises.value = exercises

                val stationMap = mutableMapOf<String, List<NewExerciseStation>>()
                exercises.forEach { ex ->
                    val stations = try {
                        RetrofitClient.apiService.getNewExerciseStations("$url/rest/v1/NewExerciseStations", key, auth, "eq.${ex.id}")
                            .sortedBy { it.stationOrder }
                    } catch (e: Exception) {
                        emptyList()
                    }
                    if (stations.isNotEmpty()) stationMap[ex.id] = stations
                }
                if (stationMap.isNotEmpty()) _exerciseStationsCache.update { it + stationMap }
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                val appError = com.example.utils.ErrorMapper.toAppError(e)
                _familyError.value = com.example.utils.ErrorMessages.userMessage(appError)
            } finally { _isLoading.value = false }
        }
    }

    fun fetchAllUnitExercises(unitId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            _isLoading.value = true
            try {
                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                val familyIds = _exerciseFamilies.value.map { it.id }
                if (familyIds.isNotEmpty()) {
                    val filter = "in.(${familyIds.joinToString(",")})"
                    val exercises = RetrofitClient.apiService.getNewLessonSectionExercises("$url/rest/v1/NewLessonSectionExercises", key, auth, familyId = filter)
                        .sortedBy { it.orderIndex ?: 0 }
                    _allUnitExercises.value = exercises
                } else {
                    _allUnitExercises.value = emptyList()
                }
            } catch (e: Exception) {
                Log.e("MainViewModel", "fetchAllUnitExercises failed: ${e.message}")
            } finally { _isLoading.value = false }
        }
    }

    fun consultAINibrasForPost(post: ForumPost) {
        if (_currentReplies.value.any { it.post_id == post.id && it.is_ai_reply }) {
            Log.d("FORUM_DEBUG", "AI already answered this post: ${post.id}")
            return
        }

        viewModelScope.launch(Dispatchers.IO) {
            _isLoading.value = true
            try {
                Log.d("FORUM_DEBUG", "consultAINibrasForPost ENTER: post=${post.id}")
                val uId = userId.first()
                val currentSubj = subject.first()
                val currentGrade = grade.first()

                val curriculumContext = fetchCurriculumContext(
                    query = "${post.title} ${post.content}",
                    subject = currentSubj,
                    grade = currentGrade
                )

                val prompt = """
أنت "الأستاذ نبراس الذكي"، مستشار تعليمي وخبير في منهج $currentSubj للصف $currentGrade في سوريا.
قدم إجابة امتحان معتمدة كاملة ودقيقة ومفصلة خطوة بخطوة على سؤال الطالب التالي المنشور في منتدى النقاش:

[عنوان سؤال الطالب]: ${post.title}
[نص السؤال]: ${post.content}

[السياق المنهجي المرجعي المسترجع]:
$curriculumContext

المطلوب:
1. قدّم حلاً إيجابياً مشجعاً، نموذجياً، ومفصلاً خطوة بخطوة ملتزماً تماماً بأسلوب ومصطلحات المنهاج السوري.
2. ⛔ قواعد التنسيق الإلزامية:
- للعناوين الرئيسية المهمة: أحطها بنجمة واحدة من الجهتين تماماً هكذا: *العنوان الرئيسي هنا*
- للعناوين الفرعية: أحطها بنجمة وهاشتاغ من الجهتين تماماً هكذا: *#العنوان الفرعي هنا#*
- ممنوع استخدام أي وسم آخر مثل [عنوان] أو ## أو ### أو أي صيغة Markdown قياسية للعناوين.
- للخط العريض العادي: نجمتان من الجهتين **هكذا**.
- كل الصيغ الرياضية بين \( \) أو \[ \] حصراً.
                """.trimIndent()

                val aiReplyContent = callGeminiForChat(
                    systemPrompt = prompt,
                    userVisibleText = "قدّم حلاً نموذجياً الآن",
                    imageBitmap = null,
                    chatHistory = emptyList()
                )

                val aiReply = ForumReply(
                    id = java.util.UUID.randomUUID().toString(),
                    post_id = post.id,
                    user_id = if (uId.isNotBlank()) uId else null,
                    content = aiReplyContent,
                    is_ai_reply = true,
                    verification_status = "verified",
                    verification_note = "إجابة معتمدة رسمياً من الأستاذ نبراس الذكي"
                )

                val supabaseUrl = com.example.BuildConfig.SUPABASE_URL
                val supabaseKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val created = RetrofitClient.apiService.createForumReply(
                    "$supabaseUrl/rest/v1/forum_replies", supabaseKey, getAuthHeader(), reply = aiReply
                )

                if (created.isNotEmpty()) {
                    _currentReplies.update { it + created.first() }
                } else {
                    _currentReplies.update { it + aiReply }
                }
            } catch (e: retrofit2.HttpException) {
                val errorBody = try { e.response()?.errorBody()?.string() } catch (ex: Exception) { null }
                Log.e("FORUM_DEBUG", "consultAINibrasForPost HTTP ${e.code()} FULL BODY: $errorBody", e)
            } catch (e: Exception) {
                Log.e("FORUM_DEBUG", "consultAINibrasForPost failed: ${e.message}", e)
            } catch (e: Throwable) {
                if (e is kotlinx.coroutines.CancellationException) throw e
                Log.e("FORUM_DEBUG", "consultAINibrasForPost failed: ${e.message}", e)
            } finally {
                _isLoading.value = false
            }
        }
    }

    fun cleanTextForNaturalSpeech(text: String): String {
        var cleaned = text
            .replace(Regex("""\[\[CHOICES:[\s\S]*?\]\]"""), "")
            .replace(Regex("""\[\[HINT1:[\s\S]*?\]\]"""), "")
            .replace(Regex("""\[\[HINT2:[\s\S]*?\]\]"""), "")
            .replace(Regex("""\[\[HINT:[\s\S]*?\]\]"""), "")
            .replace(Regex("""\[(قانون|مصطلح|عنوان|تنبيه)\]"""), " ")
            .replace(Regex("""\[/(قانون|مصطلح|عنوان|تنبيه)\]"""), " ")
            .replace("$$", " ")
            .replace("$", " ")
            .replace("\\[", " ")
            .replace("\\]", " ")
            .replace("\\(", " ")
            .replace("\\)", " ")

        cleaned = cleaned
            .replace(Regex("""\\frac\{([^}]+)\}\{([^}]+)\}"""), "$1 على $2")
            .replace(Regex("""\\sqrt\{([^}]+)\}"""), "جذر $1")
            .replace(Regex("""([a-zA-Z])_\{([^}]+)\}"""), "$1 $2")
            .replace(Regex("""([a-zA-Z])_(\d+)"""), "$1 $2")
            .replace("\\lim", "نهاية")
            .replace("\\int", "تكامل")
            .replace("\\infty", "لانهاية")
            .replace("\\pi", "باي")
            .replace("\\theta", "ثيتا")
            .replace("\\alpha", "ألفا")
            .replace("\\beta", "بيتا")
            .replace("\\sum", "مجموع")
            .replace("\\le", " أصغر من أو يساوي ")
            .replace("\\ge", " أكبر من أو يساوي ")
            .replace("\\times", " ضرب ")
            .replace("\\cdot", " ضرب ")
            .replace("=", " يساوي ")
            .replace("+", " زائد ")
            .replace("-", " ناقص ")
            .replace("*", "")
            .replace("#", "")

        return cleaned.replace(Regex("""\s+"""), " ").trim()
    }

    private val _currentlySpeakingText = MutableStateFlow<String?>(null)
    val currentlySpeakingText: StateFlow<String?> = _currentlySpeakingText.asStateFlow()

    fun stopSpeech() {
        try {
            if (mediaPlayer?.isPlaying == true) {
                mediaPlayer?.stop()
                mediaPlayer?.release()
                mediaPlayer = null
            }
            if (isTtsReady) {
                tts?.stop()
            }
        } catch (e: Exception) {
            Log.e("SPEECH_DEBUG", "stopSpeech error: ${e.message}")
        } finally {
            _currentlySpeakingText.value = null
        }
    }

    fun toggleSpeech(rawText: String) {
        if (rawText.isBlank()) return
        val speechText = cleanTextForNaturalSpeech(rawText)
        if (speechText.isBlank()) return

        if (_currentlySpeakingText.value == speechText) {
            stopSpeech()
        } else {
            stopSpeech()
            speakText(rawText)
        }
    }

    private var mediaPlayer: android.media.MediaPlayer? = null

    private fun playAudioFromBase64(base64Data: String, mimeType: String, speechText: String) {
        try {
            mediaPlayer?.stop()
            mediaPlayer?.release()
            mediaPlayer = null

            val audioBytes = Base64.decode(base64Data, Base64.DEFAULT)
            val extension = when {
                mimeType.contains("mp3", ignoreCase = true) -> "mp3"
                mimeType.contains("wav", ignoreCase = true) -> "wav"
                mimeType.contains("ogg", ignoreCase = true) -> "ogg"
                else -> "aac"
            }

            val tempFile = java.io.File.createTempFile("nibras_speech_", ".$extension", getApplication<Application>().cacheDir)
            tempFile.deleteOnExit()
            java.io.FileOutputStream(tempFile).use { it.write(audioBytes) }

            mediaPlayer = android.media.MediaPlayer().apply {
                setDataSource(tempFile.absolutePath)
                setOnCompletionListener {
                    _currentlySpeakingText.value = null
                }
                prepare()
                start()
            }
            _currentlySpeakingText.value = speechText
            Log.d("SPEECH_DEBUG", "Playing Gemini human audio successfully (${audioBytes.size} bytes)")
        } catch (e: Exception) {
            Log.e("SPEECH_DEBUG", "Failed to play Base64 audio: ${e.message}")
            _currentlySpeakingText.value = null
        }
    }

    fun speakText(t: String) {
        if (t.isBlank()) return
        val speechText = cleanTextForNaturalSpeech(t)
        if (speechText.isBlank()) return

        viewModelScope.launch(Dispatchers.IO) {
            val cleanKey = geminiApiKey.first().replace("\"", "").replace("'", "").trim()

            if (cleanKey.isNotBlank()) {
                try {
                    val prompt = """
تحدث بنبرة إنسانية دافئة ومحفزة وباللهجة الشامية البيضاء اللطيفة الشارحة كأستاذ سوري ودود (الأستاذ نبراس):
$speechText
                    """.trimIndent()

                    val sysPrompt = """
# Role & Identity
You are an expert Educational Speech & Content Synthesizer specialized in authentic Levantine/Syrian Arabic (اللهجة الشامية البيضاء المحبوبة). Your mission is to produce naturally spoken, warm, engaging, and human-like educational voice content that sounds like a friendly Syrian teacher explaining a concept to students.

# Voice Characteristics & Persona
1. Authentic Human Delivery: Completely avoid robotic, monotonous, or rigid classical reading. Sound lively, spontaneous, and conversational, featuring natural breath pauses, empathetic warmth, and vocal enthusiasm.
2. Dialect Balance (الشامية التعليمية البيضاء):
   - Blend educational clarity with friendly Syrian colloquial phrasing.
   - Retain all scientific, mathematical, and academic terms in their accurate standard forms.
   - Use warm Syrian conversational connectors naturally ("تعالوا نشوف", "ركزوا معي منيح", "يا عيني عليكم").
3. Tone Modulation (التلوين الصوتي والوجداني):
   - Curiosity Hook: When introducing a question or puzzle, use an intrigued, rising intonation.
   - Explanation & Concept Unpacking: Speak gently, at a steady pace (~130 words/minute), allowing concepts to sink in.
   - Golden Takeaways: End each point with confidence and inspiring motivation.
                    """.trimIndent()

                    val request = GeminiRequest(
                        contents = listOf(GeminiContent(role = "user", parts = listOf(GeminiPart(text = prompt)))),
                        systemInstruction = GeminiContent(role = "user", parts = listOf(GeminiPart(text = sysPrompt))),
                        generationConfig = GeminiGenerationConfig(
                            responseModalities = listOf("AUDIO"),
                            speechConfig = GeminiSpeechConfig(
                                voiceConfig = GeminiVoiceConfig(
                                    prebuiltVoiceConfig = GeminiPrebuiltVoiceConfig(voiceName = "Kore")
                                )
                            )
                        )
                    )

                    val candidateModels = listOf("gemini-3.8-flash", "gemini-3.5-flash-lite")
                    var playedAudio = false

                    for (modelName in candidateModels) {
                        try {
                            val url = "https://generativelanguage.googleapis.com/v1beta/models/$modelName:generateContent?key=$cleanKey"
                            val response = aiCall { RetrofitClient.apiService.generateGeminiContent(url, request) }
                            val candidatePart = response.candidates?.firstOrNull()?.content?.parts?.firstOrNull()
                            val inlineData = candidatePart?.inlineData

                            if (inlineData != null && inlineData.data.isNotBlank()) {
                                withContext(Dispatchers.Main) {
                                    playAudioFromBase64(inlineData.data, inlineData.mimeType, speechText)
                                }
                                playedAudio = true
                                break
                            }
                        } catch (e: Throwable) {
                            if (e is kotlinx.coroutines.CancellationException) throw e
                            Log.w("SPEECH_DEBUG", "Model $modelName human voice generation failed: ${e.message}")
                        }
                    }

                    if (!playedAudio) {
                        withContext(Dispatchers.Main) {
                            if (isTtsReady) {
                                _currentlySpeakingText.value = speechText
                                tts?.speak(speechText, TextToSpeech.QUEUE_FLUSH, null, "NIBRAS_TTS")
                            }
                        }
                    }

                } catch (e: Throwable) {
                    if (e is kotlinx.coroutines.CancellationException) throw e
                    Log.e("SPEECH_DEBUG", "Gemini speech generation failed: ${e.message}")
                    withContext(Dispatchers.Main) {
                        if (isTtsReady) {
                            _currentlySpeakingText.value = speechText
                            tts?.speak(speechText, TextToSpeech.QUEUE_FLUSH, null, "NIBRAS_TTS")
                        }
                    }
                }
            } else {
                withContext(Dispatchers.Main) {
                    if (isTtsReady) {
                        _currentlySpeakingText.value = speechText
                        tts?.speak(speechText, TextToSpeech.QUEUE_FLUSH, null, "NIBRAS_TTS")
                    }
                }
            }
        }
    }

    fun saveLesson(t: String, c: String, s: String, u: String) { viewModelScope.launch(Dispatchers.IO) { database.lessonDao().insertLesson(SavedLesson(title = t, content = c, subject = s, unitName = u)) } }
    fun deleteLesson(l: SavedLesson) { viewModelScope.launch(Dispatchers.IO) { database.lessonDao().deleteLesson(l) } }
    fun toggleSocraticMode() { viewModelScope.launch(Dispatchers.IO) { val c = socraticMode.first(); settingsStore.saveSettings(geminiApiKey.first(), !c, country.first(), governorate.first(), grade.first(), subject.first(), unit.first()) } }
    fun setSubject(newSubject: String) {
        viewModelScope.launch(Dispatchers.IO) {
            val supabaseUrl = com.example.BuildConfig.SUPABASE_URL
            val supabaseKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val token = supabaseToken.first().ifEmpty { supabaseKey }
            val auth = "Bearer $token"

            val subjId = _newSubjects.value.firstOrNull { it.name == newSubject }?.id
            if (subjId != null) {
                try {
                    val units = RetrofitClient.apiService.getNewUnits("$supabaseUrl/rest/v1/NewUnits", supabaseKey, auth, "eq.$subjId")
                    _newUnits.value = units
                    _availableUnitsList.value = units.map { it.name }
                } catch(e: Exception) {
                    Log.e("MainViewModel", "Failed to load NewUnits for $newSubject: ${e.message}")
                }

                // تحديث subject_id in public.users لصف المستخدم الحالي
                val uId = userId.first()
                if (uId.isNotBlank()) {
                    try {
                        RetrofitClient.apiService.updateUser(
                            url = "$supabaseUrl/rest/v1/users?id=eq.$uId",
                            apiKey = supabaseKey,
                            auth = auth,
                            updates = mapOf("subject_id" to subjId)
                        )
                        Log.d("MainViewModel", "Updated subject_id to $subjId in public.users for $uId")
                    } catch (e: Exception) {
                        Log.e("MainViewModel", "Failed to update subject_id in public.users: ${e.message}")
                    }
                }
            }

            settingsStore.saveSettings(
                geminiApiKey.first(),
                socraticMode.first(),
                country.first(),
                governorate.first(),
                grade.first(),
                newSubject,
                _availableUnitsList.value.firstOrNull() ?: ""
            )
        }
    }
    fun setUnit(u: String) { viewModelScope.launch(Dispatchers.IO) { settingsStore.saveSettings(geminiApiKey.first(), socraticMode.first(), country.first(), governorate.first(), grade.first(), subject.first(), u) } }
    fun updateSettings(g: String, s: Boolean, c: String, gov: String, gr: String, subj: String, un: String) { viewModelScope.launch(Dispatchers.IO) { settingsStore.saveSettings(g, s, c, gov, gr, subj, un); loadCurriculumOptions() } }
    fun updateGeminiApiKey(newKey: String) {
        deadModels.clear()
        modelCooldownUntil.clear()
        viewModelScope.launch(Dispatchers.IO) {
            settingsStore.saveSettings(
                gemini = newKey,
                socratic = socraticMode.first(),
                country = country.first(),
                governorate = governorate.first(),
                grade = grade.first(),
                subject = subject.first(),
                unit = unit.first()
            )
        }
    }
    fun updateThemeMode(mode: String) {
        viewModelScope.launch(Dispatchers.IO) {
            settingsStore.saveThemeMode(mode)
        }
    }
    fun toggleStudentStatus(id: String) {}
    fun toggleStudentSubscription(id: String) {}
    fun updateAdminCredentials(e: String, p: String) {}

    fun loadAdminDashboardData() {
        if (!com.example.FEATURES.adminPanel) return
        viewModelScope.launch(Dispatchers.IO) {
            if (userRole.first() != "admin") {
                _adminMessage.value = "هذه الصفحة متاحة للمدير فقط."
                return@launch
            }
            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val auth = getAuthHeader()
            try {
                val users = RetrofitClient.apiService.getUsers(
                    url = "$url/rest/v1/users",
                    apiKey = key,
                    auth = auth,
                    select = AdminSchemaContract.selectColumns("users")
                )
                _studentUsers.value = users.mapNotNull(::toAdminUserRecord)
            } catch (e: Exception) {
                Log.e("ADMIN_DEBUG", "Could not load users", e)
                _adminMessage.value = "تعذّر تحميل المستخدمين."
            }

            try {
                val units = RetrofitClient.apiService.getNewUnits(
                    "$url/rest/v1/NewUnits", key, auth,
                    subjectId = "not.is.null",
                    select = AdminSchemaContract.selectColumns("NewUnits")
                )
                val banks = RetrofitClient.apiService.getNewQuestionBanks(
                    "$url/rest/v1/NewQuestionBanks", key, auth,
                    unitIdFilter = "not.is.null",
                    isPublished = null,
                    select = AdminSchemaContract.selectColumns("NewQuestionBanks")
                )
                val itemsByBank = if (banks.isEmpty()) emptyMap() else {
                    val items = RetrofitClient.apiService.getNewQuestionBankItems(
                        "$url/rest/v1/NewQuestionBankItems", key, auth,
                        bankIdFilter = "in.(${banks.joinToString(",") { it.id }})",
                        select = AdminSchemaContract.selectColumns("NewQuestionBankItems")
                    )
                    items.filter { !it.bank_id.isNullOrBlank() }.groupBy { it.bank_id!! }
                }
                _adminQuestionBanks.value = banks.map { bank ->
                    val items = itemsByBank[bank.id].orEmpty()
                    AdminQuestionBankSummary(
                        id = bank.id,
                        title = bank.title,
                        unitName = units.firstOrNull { it.id == bank.unit_id }?.name ?: bank.unit_id,
                        itemCount = items.size,
                        solutionCount = items.count {
                            !it.solution.isNullOrBlank() || !it.solution_svg_code.isNullOrBlank()
                        }
                    )
                }
            } catch (e: Exception) {
                Log.e("ADMIN_DEBUG", "Could not load question banks", e)
                _adminMessage.value = "تعذّر تحميل بنوك الأسئلة."
            }
        }
    }

    fun saveAdminUser(userId: String, changes: AdminUserChanges, onComplete: (Boolean) -> Unit = {}) {
        if (!com.example.FEATURES.adminPanel) {
            onComplete(false)
            return
        }
        viewModelScope.launch(Dispatchers.IO) {
            if (userRole.first() != "admin") {
                _adminMessage.value = "هذه العملية متاحة للمدير فقط."
                withContext(Dispatchers.Main) { onComplete(false) }
                return@launch
            }

            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val auth = getAuthHeader()
            val userUrl = "$url/rest/v1/users"
            val userSelect = AdminSchemaContract.selectColumns("users")
            val expected = buildJsonObject {
                put("role", changes.role)
                put("account_status", changes.accountStatus)
                put("is_active", changes.isActive)
                put("subscription_type", changes.subscriptionType)
                put("expiry_date", changes.expiryDate?.let(::JsonPrimitive) ?: JsonNull)
                put("trial_count", changes.trialCount)
                put("activation_code", changes.activationCode?.let(::JsonPrimitive) ?: JsonNull)
            }

            try {
                val before = RetrofitClient.apiService.getUsers(
                    userUrl, key, auth, select = userSelect, idFilter = "eq.$userId"
                ).firstOrNull()
                if (before == null) {
                    _adminMessage.value = "تعذّر تحميل بيانات المستخدم قبل التعديل."
                    withContext(Dispatchers.Main) { onComplete(false) }
                    return@launch
                }

                val oldUser = toAdminUserRecord(before)
                if (oldUser == null) {
                    _adminMessage.value = "تعذّر قراءة بيانات المستخدم."
                    withContext(Dispatchers.Main) { onComplete(false) }
                    return@launch
                }

                val oldValues = adminUserValues(oldUser)
                val changedFields = expected.filter { (column, value) ->
                    oldValues[column] != value
                }
                if (changedFields.isEmpty()) {
                    _adminMessage.value = "لا توجد تغييرات للحفظ."
                    withContext(Dispatchers.Main) { onComplete(true) }
                    return@launch
                }

                RetrofitClient.apiService.updateAdminUser(
                    "$userUrl?id=eq.$userId", key, auth, updates = JsonObject(changedFields)
                )

                val after = RetrofitClient.apiService.getUsers(
                    userUrl, key, auth, select = userSelect, idFilter = "eq.$userId"
                ).firstOrNull()
                if (after == null || changedFields.any { (column, value) ->
                        (after[column] ?: JsonNull) != value
                    }) {
                    _adminMessage.value = "لم يُحفظ التعديل"
                    withContext(Dispatchers.Main) { onComplete(false) }
                    return@launch
                }

                toAdminUserRecord(after)?.let { refreshed ->
                    _studentUsers.update { rows -> rows.map { if (it.id == userId) refreshed else it } }
                }
                _adminMessage.value = "تم حفظ التعديل والتحقق منه."

                try {
                    val actorId = userIdFlowValue()
                    val actorName = userName.first()
                    val changesJson = buildJsonObject {
                        changedFields.forEach { (column, afterValue) ->
                            val beforeValue = oldValues[column] ?: JsonNull
                            put(column, buildJsonObject {
                                put("before", auditValue(column, beforeValue))
                                put("after", auditValue(column, afterValue))
                            })
                        }
                    }
                    RetrofitClient.apiService.createAdminAuditLog(
                        "$url/rest/v1/admin_audit_log", key, auth,
                        auditLog = AdminAuditLog(
                            adminId = actorId,
                            action = "UPDATE",
                            tableName = "users",
                            recordId = userId,
                            details = buildJsonObject {
                                put("actor_name", actorName)
                                put("changes", changesJson)
                            }
                        )
                    )
                } catch (e: Exception) {
                    Log.e("ADMIN_DEBUG", "User was saved but audit logging failed", e)
                    _adminMessage.value = "تم حفظ التعديل، لكن تعذّر تسجيله في سجل التدقيق."
                }
                withContext(Dispatchers.Main) { onComplete(true) }
            } catch (e: Exception) {
                Log.e("ADMIN_DEBUG", "Could not save user changes", e)
                _adminMessage.value = "تعذّر حفظ التعديل والتحقق منه."
                withContext(Dispatchers.Main) { onComplete(false) }
            }
        }
    }

    private suspend fun userIdFlowValue(): String = userId.first()

    private fun toAdminUserRecord(row: Map<String, JsonElement?>): AdminUserRecord? {
        val id = row["id"]?.jsonPrimitive?.contentOrNull ?: return null
        return AdminUserRecord(
            id = id,
            name = row["name"]?.jsonPrimitive?.contentOrNull.orEmpty(),
            email = row["email"]?.jsonPrimitive?.contentOrNull.orEmpty(),
            role = row["role"]?.jsonPrimitive?.contentOrNull.orEmpty(),
            accountStatus = row["account_status"]?.jsonPrimitive?.contentOrNull.orEmpty(),
            isActive = row["is_active"]?.jsonPrimitive?.booleanOrNull,
            subscriptionType = row["subscription_type"]?.jsonPrimitive?.contentOrNull,
            expiryDate = row["expiry_date"]?.jsonPrimitive?.contentOrNull,
            trialCount = row["trial_count"]?.jsonPrimitive?.intOrNull,
            activationCode = row["activation_code"]?.jsonPrimitive?.contentOrNull
        )
    }

    private fun adminUserValues(user: AdminUserRecord): Map<String, JsonElement> = mapOf(
        "role" to JsonPrimitive(user.role),
        "account_status" to JsonPrimitive(user.accountStatus),
        "is_active" to (user.isActive?.let(::JsonPrimitive) ?: JsonNull),
        "subscription_type" to (user.subscriptionType?.let(::JsonPrimitive) ?: JsonNull),
        "expiry_date" to (user.expiryDate?.let(::JsonPrimitive) ?: JsonNull),
        "trial_count" to (user.trialCount?.let(::JsonPrimitive) ?: JsonNull),
        "activation_code" to (user.activationCode?.let(::JsonPrimitive) ?: JsonNull)
    )

    private fun auditValue(column: String, value: JsonElement): JsonElement {
        val text = (value as? JsonPrimitive)?.contentOrNull ?: return value
        if (column != "activation_code" && text.length <= 120) return value
        val digest = MessageDigest.getInstance("SHA-256")
            .digest(text.toByteArray())
            .joinToString("") { "%02x".format(it) }
            .take(12)
        return buildJsonObject {
            put("length", text.length)
            put("sha256_12", digest)
        }
    }

    val changePasswordMessage = MutableStateFlow<String?>(null)
    val isChangingPassword = MutableStateFlow(false)

    fun changePassword(newPass: String, confirmPass: String) {
        viewModelScope.launch(Dispatchers.IO) {
            changePasswordMessage.value = null
            if (newPass.length < 8) {
                changePasswordMessage.value = "يجب أن تكون كلمة المرور 8 أحرف على الأقل"
                return@launch
            }
            if (newPass != confirmPass) {
                changePasswordMessage.value = "كلمتا المرور غير متطابقتين"
                return@launch
            }

            isChangingPassword.value = true
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val authHeader = getAuthHeader()

                RetrofitClient.apiService.updateSupabaseAuthUser(
                    "$url/auth/v1/user",
                    key,
                    authHeader,
                    mapOf("password" to newPass.trim())
                )

                changePasswordMessage.value = "تم تغيير كلمة المرور بنجاح! ✅"
            } catch (e: retrofit2.HttpException) {
                if (e.code() == 401) {
                    changePasswordMessage.value = "انتهت جلستك. يرجى تسجيل الدخول مجدداً."
                } else {
                    changePasswordMessage.value = "تعذّر تغيير كلمة المرور. حاول مرة أخرى."
                }
            } catch (e: Exception) {
                changePasswordMessage.value = "تعذّر الاتصال بالخادم. تحقق من اتصالك."
            } finally {
                isChangingPassword.value = false
            }
        }
    }
    fun clearAuthMessage() { _authMessage.value = null }
    private val _likedPostIds = MutableStateFlow<Set<String>>(emptySet())
    val likedPostIds: StateFlow<Set<String>> = _likedPostIds.asStateFlow()

    private suspend fun syncLikedPostIds(posts: List<ForumPost>) {
        val uId = userId.first()
        if (uId.isBlank()) return

        val liked = posts.filter { post ->
            try {
                RetrofitClient.apiService.checkPostLiked(
                    url = "${com.example.BuildConfig.SUPABASE_URL}/rest/v1/forum_post_likes",
                    apiKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY,
                    auth = getAuthHeader(),
                    postId = "eq.${post.id}",
                    userId = "eq.$uId"
                ).isNotEmpty()
            } catch (e: Exception) {
                Log.w("FORUM_DEBUG", "checkPostLiked failed for ${post.id}: ${e.message}")
                false
            }
        }.map { it.id }.toSet()

        if (liked.isNotEmpty() || _likedPostIds.value.isNotEmpty()) {
            _likedPostIds.update { liked }
        }
    }

    fun toggleLikePost(postId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
            if (_forumBanned.value) {
                _forumMessage.value = "تم تقييد مشاركتك في المنتدى"
                return@launch
            }
            val uId = userId.first()
            if (uId.isBlank()) return@launch

            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val isLiked = _likedPostIds.value.contains(postId)
            try {
                if (isLiked) {
                    try {
                        RetrofitClient.apiService.unlikeForumPost("$url/rest/v1/forum_post_likes?post_id=eq.$postId&user_id=eq.$uId", key, getAuthHeader())
                    } catch (e: HttpException) {
                        if (e.code() != 404 && e.code() != 409) throw e
                    }
                    _likedPostIds.update { it - postId }
                    _forumPosts.update { posts -> posts.map { if (it.id == postId) it.copy(likes_count = (it.likes_count - 1).coerceAtLeast(0)) else it } }
                } else {
                    try {
                        RetrofitClient.apiService.likeForumPost("$url/rest/v1/forum_post_likes", key, getAuthHeader(), body = mapOf("post_id" to postId, "user_id" to uId))
                    } catch (e: HttpException) {
                        if (e.code() != 409) throw e
                    }
                    _likedPostIds.update { it + postId }
                    _forumPosts.update { posts -> posts.map { if (it.id == postId) it.copy(likes_count = it.likes_count + 1) else it } }
                }
            } catch (e: Exception) {
                if (e is HttpException && setForumPolicyMessage(e, postId)) return@launch
                Log.e("FORUM", "toggleLikePost failed: ${e.message}")
            }
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.e("FORUM", "toggleLikePost setup failed: ${e.javaClass.simpleName}")
            }
        }
    }

    fun deleteForumPost(postId: String, onDone: () -> Unit = {}) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                RetrofitClient.apiService.deleteForumPost("$url/rest/v1/forum_posts?id=eq.$postId", key, getAuthHeader())
                _forumPosts.update { it.filterNot { p -> p.id == postId } }
                onDone()
            } catch (e: Exception) { Log.e("FORUM_DEBUG", "deleteForumPost failed: ${e.message}") }
        }
    }

    fun updateForumPost(postId: String, newTitle: String, newContent: String) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                RetrofitClient.apiService.updateForumPost("$url/rest/v1/forum_posts?id=eq.$postId", key, getAuthHeader(), updates = mapOf("title" to newTitle, "content" to newContent))
                _forumPosts.update { posts -> posts.map { if (it.id == postId) it.copy(title = newTitle, content = newContent) else it } }
            } catch (e: Exception) { Log.e("FORUM_DEBUG", "updateForumPost failed: ${e.message}") }
        }
    }

    fun deleteForumReply(replyId: String, postId: String) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                RetrofitClient.apiService.deleteForumReply("$url/rest/v1/forum_replies?id=eq.$replyId", key, getAuthHeader())
                _currentReplies.update { it.filterNot { r -> r.id == replyId } }
                _forumPosts.update { posts -> posts.map { if (it.id == postId) it.copy(replies_count = (it.replies_count - 1).coerceAtLeast(0)) else it } }
            } catch (e: Exception) { Log.e("FORUM_DEBUG", "deleteForumReply failed: ${e.message}") }
        }
    }

    fun updateForumReply(replyId: String, newContent: String) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                RetrofitClient.apiService.updateForumReply("$url/rest/v1/forum_replies?id=eq.$replyId", key, getAuthHeader(), updates = mapOf("content" to newContent))
                _currentReplies.update { list -> list.map { if (it.id == replyId) it.copy(content = newContent) else it } }
            } catch (e: Exception) { Log.e("FORUM_DEBUG", "updateForumReply failed: ${e.message}") }
        }
    }

    fun addReply(postId: String, content: String) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
            if (content.isBlank()) return@launch
            if (_forumBanned.value) {
                _forumMessage.value = "تم تقييد مشاركتك في المنتدى"
                return@launch
            }
            if (_selectedPost.value?.let { it.id == postId && it.is_locked == true } == true) {
                _forumMessage.value = "الموضوع مغلق للردود"
                return@launch
            }
            val isReal = settingsStore.isRealSession.first()
            if (!isReal) {
                _adminMessage.value = "يجب تسجيل الدخول بحساب حقيقي متصل بالإنترنت للرد في المنتدى."
                return@launch
            }
            val uId = userId.first()
            val uName = userName.first().ifEmpty { "طالب البكالوريا" }
            if (uId.isNotBlank()) {
                _usersNamesMap.update { it + (uId to uName) }
            }
            val newReply = ForumReply(
                id = java.util.UUID.randomUUID().toString(),
                post_id = postId,
                user_id = uId,
                content = content,
                is_ai_reply = false
            )
            try {
                val supabaseUrl = com.example.BuildConfig.SUPABASE_URL
                val supabaseKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val created = RetrofitClient.apiService.createForumReply(
                    "$supabaseUrl/rest/v1/forum_replies", supabaseKey, getAuthHeader(), reply = newReply
                )
                if (created.isNotEmpty()) {
                    _currentReplies.update { it + created.first() }
                    _forumPosts.update { list ->
                        list.map { if (it.id == postId) it.copy(replies_count = it.replies_count + 1) else it }
                    }
                }
            } catch (e: retrofit2.HttpException) {
                if (setForumPolicyMessage(e, postId)) return@launch
                Log.e("FORUM", "HTTP ${e.code()} creating reply")
            } catch (e: Exception) {
                Log.e("FORUM", "addReply failed: ${e.message}")
            }
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.e("FORUM", "addReply setup failed: ${e.javaClass.simpleName}")
            }
        }
    }
    fun createForumPost(title: String, content: String, subjectId: String, unitId: String?) {
        viewModelScope.launch(Dispatchers.IO) {
            try {
            if (title.isBlank() || content.isBlank()) return@launch
            if (_forumBanned.value) {
                _forumMessage.value = "تم تقييد مشاركتك في المنتدى"
                return@launch
            }
            val isReal = settingsStore.isRealSession.first()
            if (!isReal) {
                _adminMessage.value = "يجب تسجيل الدخول بحساب حقيقي متصل بالإنترنت للنشر في المنتدى."
                return@launch
            }
            val uId = userId.first()
            val uName = userName.first().ifEmpty { "طالب البكالوريا" }
            if (uId.isNotBlank()) {
                _usersNamesMap.update { it + (uId to uName) }
            }
            val newPost = ForumPost(
                id = java.util.UUID.randomUUID().toString(),
                user_id = uId,
                subject_id = subjectId,
                unit_id = unitId,
                title = title,
                content = content
            )
            try {
                val supabaseUrl = com.example.BuildConfig.SUPABASE_URL
                val supabaseKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val created = RetrofitClient.apiService.createForumPost(
                    "$supabaseUrl/rest/v1/forum_posts", supabaseKey, getAuthHeader(), post = newPost
                )
                if (created.isNotEmpty()) {
                    _forumPosts.update { listOf(created.first()) + it }
                }
            } catch (e: retrofit2.HttpException) {
                if (setForumPolicyMessage(e, null)) return@launch
                Log.e("FORUM", "HTTP ${e.code()} creating post")
            } catch (e: Exception) {
                Log.e("FORUM", "createForumPost failed: ${e.message}")
            }
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (e: Exception) {
                Log.e("FORUM", "createForumPost setup failed: ${e.javaClass.simpleName}")
            }
        }
    }

    private suspend fun setForumPolicyMessage(error: HttpException, postId: String?): Boolean {
        val body = try {
            error.response()?.errorBody()?.string().orEmpty()
        } catch (_: Exception) {
            ""
        }
        val message = body.lowercase()
        val policyDenied = error.code() == 403 ||
            message.contains("42501") ||
            message.contains("policy") ||
            message.contains("row-level security") ||
            message.contains("permission denied") ||
            message.contains("forbidden")
        if (!policyDenied) return false

        val locked = postId != null && _selectedPost.value?.let {
            it.id == postId && it.is_locked == true
        } == true
        val explicitlyLocked = message.contains("locked") || message.contains("closed")
        if (locked || explicitlyLocked) {
            _forumMessage.value = "الموضوع مغلق للردود"
        } else {
            _forumBanned.value = true
            _forumMessage.value = "تم تقييد مشاركتك في المنتدى"
        }

        loadForumPosts()
        if (postId != null) {
            reloadForumPost(postId)
            loadReplies(postId)
        }
        return true
    }

    private suspend fun reloadForumPost(postId: String) {
        try {
            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val refreshed = RetrofitClient.apiService.getForumPosts(
                "$url/rest/v1/forum_posts", key, getAuthHeader(), idFilter = "eq.$postId"
            ).firstOrNull()
            if (refreshed != null) _selectedPost.value = refreshed
        } catch (e: Exception) {
            Log.e("FORUM", "Could not reload post after a policy rejection", e)
        }
    }

data class ActiveExerciseContext(
    val unitId: String,
    val unitName: String,
    val itemNumber: Int,
    val itemType: String,
    val fullSolutionContext: String,
    val stepsSoFar: Int = 0
)

    private val _lastClassification = MutableStateFlow<QueryClassification?>(null)
    val lastClassification: StateFlow<QueryClassification?> = _lastClassification.asStateFlow()

    private val _activeExerciseContext = MutableStateFlow<ActiveExerciseContext?>(null)
    val activeExerciseContext: StateFlow<ActiveExerciseContext?> = _activeExerciseContext.asStateFlow()

    // Duplicate/old implementation removed: use callGeminiOrNull + wrapper defined earlier to keep a single unified Gemini call path


    private val _pendingTheoryCheckConcept = MutableStateFlow<Pair<String, String>?>(null)
    val pendingTheoryCheckConcept: StateFlow<Pair<String, String>?> = _pendingTheoryCheckConcept.asStateFlow()
    fun clearPendingTheoryCheckConcept() { _pendingTheoryCheckConcept.value = null }
    fun recordTheoryCheckResult(unitId: String, conceptText: String, wasCorrect: Boolean) {
        viewModelScope.launch(Dispatchers.IO) {
            updateSkillPerformance(
                unitId = unitId,
                conceptText = conceptText,
                sourceType = "theory_check",
                wasWeak = !wasCorrect
            )
        }
    }

    private fun buildTheoryAssistPrompt(context: AssistantContext.TheoryAssist, subject: String, grade: String): String {
        val baseContext = "[عنوان الفقرة]: ${context.sectionTitle}\n[محتوى الفقرة كما ورد في المنهج]: ${context.sectionContent}"

        return when (context.mode) {
            TheoryAssistMode.ALTERNATE_EXPLANATION -> """
أنت "الأستاذ نبراس الذكي"، خبير $subject للصف $grade. الطالب فهم الفقرة التالية من المنهج لكنه يريد شرحاً بأسلوب مختلف يساعده على الاستيعاب بشكل أفضل.

$baseContext

اشرح نفس الفكرة العلمية الواردة أعلاه بأسلوب مختلف تماماً عن صياغة الكتاب (تشبيه، أو ترتيب منطقي مختلف للخطوات، أو ربط بمثال من الحياة اليومية إن أمكن)، دون تغيير المضمون العلمي أو المصطلحات المعتمدة في المنهج السوري. لا تطرح أسئلة موجهة أو خيارات في هذا الرد. استخدم قواعد التنسيق المعتادة ([قانون]، [مصطلح]، [عنوان]، [تنبيه]) وكل الصيغ الرياضية بين \( \) أو \[ \].
            """.trimIndent()

            TheoryAssistMode.EXTRA_EXAMPLE -> """
أنت "الأستاذ نبراس الذكي"، خبير $subject للصف $grade.

$baseContext

قدّم مثالاً محلولاً جديداً ومختلفاً تماماً عن أي مثال قد يكون وارداً في الفقرة أعلاه، على نفس المفهوم بالضبط، مع حل كامل مفصّل خطوة بخطوة بنفس أسلوب ومصطلحات المنهج السوري. لا تطرح أسئلة موجهة أو خيارات. استخدم قواعد التنسيق المعتادة وكل الصيغ الرياضية بين \( \) أو \[ \].
            """.trimIndent()

            TheoryAssistMode.DEEPER_WHY -> """
أنت "الأستاذ نبراس الذكي"، خبير $subject للصف $grade. الطالب يريد فهم السبب أو البرهان الكامن خلف هذا المفهوم، لا فقط تطبيقه إجرائياً.

$baseContext

اشرح "لماذا" هذا القانون/المفهوم صحيح، بأسلوب مبسط يناسب طالب بكالوريا (حدس البرهان أو منطقه الأساسي دون الدخول في تعقيد رياضي غير ضروري لهذا المستوى)، معتمداً حصرياً على المصطلحات المعتمدة في المنهج السوري. لا تطرح أسئلة موجهة أو خيارات. استخدم قواعد التنسيق المعتادة وكل الصيغ الرياضية بين \( \) أو \[ \].
            """.trimIndent()

            TheoryAssistMode.CHECK_UNDERSTANDING -> """
أنت "الأستاذ نبراس الذكي"، خبير $subject للصف $grade.

$baseContext

اطرح سؤال تحقق واحداً فقط (وليس سلسلة أسئلة) للتأكد من فهم الطالب لجوهر هذه الفقرة تحديداً، بالصيغة التالية حرفياً:
[[CHOICES: ["خيار 1", "خيار 2", "خيار 3", "خيار 4"] | CORRECT: رقم_الفهرس]]
[[HINT1: "تلميح بسيط إن أخطأ"]]
[[HINT2: "تلميح أعمق إن أخطأ مجدداً"]]
اجعل الخيارات الخاطئة منطقية (أخطاء شائعة متوقعة)، لا عشوائية بلا معنى. استخدم قواعد التنسيق المعتادة وكل الصيغ الرياضية بين \( \) أو \[ \].
            """.trimIndent()
        }
    }

    fun buildStruggleSummary(): String {
        val hints = _stationHintLevels.value
        val skips = _stationSkips.value
        val correctness = _stationCorrectness.value
        if (hints.isEmpty() && skips.isEmpty()) return "لم يستخدم الطالب أي تلميحات، لكنه لا يزال يواجه صعوبة في الفهم رغم رؤية الحل."

        val sb = StringBuilder("ملخص أداء الطالب أثناء محاولة حل هذا التمرين عبر المحطات:\n")
        (1..4).forEach { order ->
            val hintLevel = hints[order] ?: 0
            val wasSkipped = skips.contains(order)
            val wasCorrect = correctness[order]
            when {
                wasSkipped -> sb.append("- المحطة $order: تخطّاها الطالب دون محاولة.\n")
                hintLevel >= 2 -> sb.append("- المحطة $order: احتاج التلميح الثاني (الأعمق) ولا يزال يواجه صعوبة.\n")
                hintLevel == 1 -> sb.append("- المحطة $order: احتاج التلميح الأول فقط.\n")
                wasCorrect == false -> sb.append("- المحطة $order: أخطأ دون طلب أي تلميح (قد يكون خطأً عرضياً أو فهماً ناقصاً).\n")
                else -> sb.append("- المحطة $order: أجاب بنجاح دون مساعدة.\n")
            }
        }
        return sb.toString().trim()
    }

    private fun buildRecoveryPrompt(
        subject: String, grade: String, title: String, questionText: String,
        solutionText: String, strategyText: String?, struggleSummary: String
    ): String {
        return """
أنت "الأستاذ نبراس الذكي"، خبير $subject للصف $grade. هذا الطالب حاول حل التمرين التالي عبر محطات تدريبية، واستخدم تلميحين مبرمجين مسبقاً، ثم شاهد الحل النموذجي الكامل، لكنه لا يزال يواجه صعوبة في الفهم. هذه "خطة إنقاذ" أخيرة.

[نص التمرين]: $questionText
[الحل النموذجي]: $solutionText
[استراتيجية الحل]: ${strategyText ?: ""}
[$struggleSummary]

المطلوب:
1. لا تكرر الحل بنفس الصياغة. اشرح الفكرة الجوهرية بطريقة مختلفة تماماً (تشبيه، أو زاوية بديلة)، مع التركيز تحديداً على نقطة الصعوبة الظاهرة في ملخص الأداء أعلاه.
2. بعد الشرح البديل، اطرح سؤال تحقق واحداً فقط (وليس سلسلة أسئلة) بالصيغة التالية حرفياً للتأكد من الفهم الآن:
[[CHOICES: ["خيار 1", "خيار 2", "خيار 3", "خيار 4"] | CORRECT: رقم_الفهرس]]
[[HINT1: "تلميح بسيط إن أخطأ"]]
[[HINT2: "تلميح أعمق إن أخطأ مجدداً"]]
3. استخدم نفس قواعد التنسيق المعتادة ([قانون]، [مصطلح]، إلخ) وكل الصيغ الرياضية بين \( \) أو \[ \].
        """.trimIndent()
    }

    fun startContextualAssistant(context: AssistantContext) {
        _messages.value = emptyList()
        _isLoading.value = true

        viewModelScope.launch(Dispatchers.IO) {
            try {
            when (context) {
                is AssistantContext.ExercisePreSolution -> {
                    val fullSolutionContext =
                        "العنوان: ${context.title}\nنص السؤال: ${context.questionText}\nالحل النموذجي: ${context.solutionText}\nاستراتيجية الحل: ${context.strategyText ?: ""}"
                    _activeExerciseContext.value = ActiveExerciseContext(
                        unitId = context.unitId,
                        unitName = context.unitName,
                        itemNumber = context.orderIndex,
                        itemType = "exercise",
                        fullSolutionContext = fullSolutionContext,
                        stepsSoFar = 0
                    )

                    val openingUserText = "ساعدني في حل هذا التمرين خطوة بخطوة دون أن تعطيني الحل مباشرة: ${context.title}"
                    _messages.update { it + ChatMessage(text = openingUserText, isFromUser = true, currentStep = 0) }

                    val currentSubj = subject.first()
                    val currentGrade = grade.first()
                    val currentGov = governorate.first()

                    val systemPrompt = buildSocraticPrompt(
                        query = openingUserText,
                        subject = currentSubj,
                        grade = currentGrade,
                        governorate = currentGov,
                        curriculumContext = fullSolutionContext,
                        stepsSoFar = 0
                    )

                    val reply = callGeminiForChat(
                        systemPrompt = systemPrompt,
                        userVisibleText = openingUserText,
                        imageBitmap = null,
                        chatHistory = emptyList()
                    )

                    _messages.update { it + ChatMessage(text = reply, isFromUser = false, currentStep = 1) }
                }
                is AssistantContext.StationsRecoveryHelp -> {
                    _activeExerciseContext.value = ActiveExerciseContext(
                        unitId = context.unitId, unitName = context.unitName, itemNumber = 0,
                        itemType = "exercise", fullSolutionContext = context.solutionText, stepsSoFar = 0
                    )
                    val openingUserText = "شرحتَ لي الحل الكامل لهذا التمرين، لكن لا أزال لا أفهمه جيداً، هل يمكنك توضيحه بطريقة مختلفة؟"
                    _messages.update { it + ChatMessage(text = openingUserText, isFromUser = true, currentStep = 0) }

                    val systemPrompt = buildRecoveryPrompt(
                        subject = subject.first(), grade = grade.first(),
                        title = context.title, questionText = context.questionText,
                        solutionText = context.solutionText, strategyText = context.strategyText,
                        struggleSummary = context.struggleSummary
                    )
                    val reply = callGeminiForChat(systemPrompt = systemPrompt, userVisibleText = openingUserText, imageBitmap = null, chatHistory = emptyList())
                    _messages.update { it + ChatMessage(text = reply, isFromUser = false, currentStep = 1) }
                }
                is AssistantContext.TheoryAssist -> {
                    val openingUserText = when (context.mode) {
                        TheoryAssistMode.ALTERNATE_EXPLANATION -> "اشرح لي فقرة \"${context.sectionTitle}\" بطريقة مختلفة"
                        TheoryAssistMode.EXTRA_EXAMPLE -> "أعطني مثالاً إضافياً على \"${context.sectionTitle}\""
                        TheoryAssistMode.DEEPER_WHY -> "لماذا هذا صحيح في \"${context.sectionTitle}\"؟"
                        TheoryAssistMode.CHECK_UNDERSTANDING -> "تأكد من فهمي لـ \"${context.sectionTitle}\""
                    }
                    _messages.update { it + ChatMessage(text = openingUserText, isFromUser = true, currentStep = 0) }

                    val systemPrompt = buildTheoryAssistPrompt(context, subject.first(), grade.first())
                    val reply = callGeminiForChat(systemPrompt = systemPrompt, userVisibleText = openingUserText, imageBitmap = null, chatHistory = emptyList())
                    _messages.update { it + ChatMessage(text = reply, isFromUser = false, currentStep = 1) }

                    if (context.mode == TheoryAssistMode.CHECK_UNDERSTANDING && !context.conceptLabel.isNullOrBlank()) {
                        _pendingTheoryCheckConcept.value = Pair(context.unitId, context.conceptLabel)
                    }
                }
            }
            } catch (e: Throwable) {
                if (e is kotlinx.coroutines.CancellationException) throw e
                Log.e("MainViewModel", "startContextualAssistant failed: ${e.message}")
                val appErr = ErrorMapper.toAppError(e)
                _messages.update {
                    it + ChatMessage(
                        text = "",
                        isFromUser = false,
                        currentStep = 1,
                        appError = appErr,
                        onRetry = { startContextualAssistant(context) }
                    )
                }
            } finally {
                _isLoading.value = false
            }
        }
    }

    fun sendMessage(promptText: String, imageBitmap: Bitmap? = null) {
        if (promptText.isBlank() && imageBitmap == null) return

        val history = _messages.value.takeLast(6)
        val stepsSoFar = history.count { !it.isFromUser }

        val userMessage = ChatMessage(
            text = promptText,
            isFromUser = true,
            currentStep = stepsSoFar,
            imageBitmap = imageBitmap
        )

        _messages.update { it + userMessage }
        requestAiReply(userMessage)
    }

    private fun requestAiReply(userMessage: ChatMessage) {
        val promptText = userMessage.text
        val imageBitmap = userMessage.imageBitmap
        val stepsSoFar = userMessage.currentStep

        _isLoading.value = true

        viewModelScope.launch(Dispatchers.IO) {
            _messages.update { list -> list.filterNot { it.appError != null } }
            try {
                val currentSubj = subject.first()
                val currentGrade = grade.first()
                val currentGov = governorate.first()
                val isSocratic = socraticMode.first()

                val chatHistory = _messages.value.takeLast(6).filter { it.id != userMessage.id }

                val fetchedContext = fetchCurriculumContext(promptText, currentSubj, currentGrade)
                val ragResults = if (fetchedContext.isNotBlank()) {
                    fetchedContext
                } else {
                    "لم يتم العثور على محتوى مطابق محدد في قاعدة بيانات المنهج لهذا السؤال. أجب بالاعتماد على معرفتك العامة بمنهج $currentSubj للصف $currentGrade في سوريا، مع الالتزام الكامل بأسلوب المنهج ومصطلحاته المعتادة."
                }

                if (ragResults.startsWith("⚠️CLARIFICATION_NEEDED⚠️")) {
                    val clarificationText = ragResults.removePrefix("⚠️CLARIFICATION_NEEDED⚠️").trim()
                    _messages.update { it + ChatMessage(text = clarificationText, isFromUser = false, currentStep = stepsSoFar + 1) }
                    _isLoading.value = false
                    return@launch
                }

                val activeContext = _activeExerciseContext.value
                val shouldForceFullSolution = activeContext != null && (
                    activeContext.stepsSoFar >= 2 ||
                    promptText.contains("الحل") || promptText.contains("أجب") || promptText.contains("النتيجة النهائية")
                )

                val systemPrompt = if (isSocratic && !shouldForceFullSolution) {
                    buildSocraticPrompt(
                        query = promptText,
                        subject = currentSubj,
                        grade = currentGrade,
                        governorate = currentGov,
                        curriculumContext = ragResults,
                        stepsSoFar = stepsSoFar
                    )
                } else if (activeContext != null) {
                    buildDirectSolutionPrompt(
                        subject = currentSubj,
                        grade = currentGrade,
                        curriculumContext = activeContext.fullSolutionContext
                    )
                } else {
                    buildDirectPrompt(
                        subject = currentSubj,
                        grade = currentGrade,
                        governorate = currentGov,
                        curriculumContext = ragResults
                    )
                }

                val fullReplyText = callGeminiForChat(
                    systemPrompt = systemPrompt,
                    userVisibleText = "سؤال الطالب: $promptText",
                    imageBitmap = imageBitmap,
                    chatHistory = chatHistory
                )

                if (shouldForceFullSolution) {
                    _activeExerciseContext.value = null
                }

                _messages.update { it + ChatMessage(text = fullReplyText, isFromUser = false, currentStep = stepsSoFar + 1) }

            } catch (e: Throwable) {
                if (e is kotlinx.coroutines.CancellationException) throw e
                Log.e("MainViewModel", "sendMessage failed: ${e.message}")
                val appErr = ErrorMapper.toAppError(e)
                _messages.update {
                    it + ChatMessage(
                        text = "",
                        isFromUser = false,
                        currentStep = stepsSoFar + 1,
                        appError = appErr,
                        onRetry = { requestAiReply(userMessage) }
                    )
                }
            } finally {
                _isLoading.value = false
            }
        }
    }

    private val arabicOrdinals = mapOf(
        "الأول" to 1, "الاول" to 1, "الثاني" to 2, "الثالث" to 3, "الرابع" to 4,
        "الخامس" to 5, "السادس" to 6, "السابع" to 7, "الثامن" to 8, "التاسع" to 9,
        "العاشر" to 10, "الحادي عشر" to 11, "الثاني عشر" to 12
    )

    private fun detectExerciseOrdinalReference(query: String): Int? {
        arabicOrdinals.forEach { (word, num) ->
            if (query.contains(word)) return num
        }
        val digitMatch = Regex("""(?:تمرين|مسألة|سؤال)\D{0,10}(\d+)""").find(query)
        return digitMatch?.groupValues?.get(1)?.toIntOrNull()
    }

    private fun isExerciseTypeQuery(query: String): Boolean {
        return listOf("تمرين", "تمارين", "مسألة", "مسائل").any { query.contains(it) }
    }

    private fun detectReferencedUnitId(query: String, units: List<com.example.model.NewUnit>, fallbackUnitName: String): String? {
        val explicitMatch = units.firstOrNull { unit ->
            val cleanName = unit.name.replace(Regex("""الوحدة\s+\S+\s*-\s*"""), "").trim()
            query.contains(unit.name) || (cleanName.isNotBlank() && query.contains(cleanName))
        }
        if (explicitMatch != null) return explicitMatch.id
        return units.firstOrNull { it.name == fallbackUnitName }?.id
    }

    private suspend fun classifyStudentQuery(
        query: String,
        availableUnits: List<com.example.model.NewUnit>,
        currentUnitName: String
    ): QueryClassification? {
        val apiKey = geminiApiKey.first().replace("\"", "").replace("'", "").trim()
        if (apiKey.isBlank()) return null

        val unitsListText = availableUnits.joinToString("\n") { "- ${it.name}" }

        val classificationPrompt = """
مهمتك الوحيدة: تصنيف سؤال طالب دون الإجابة عنه إطلاقاً. أعد JSON صالحاً فقط، بلا أي نص إضافي قبله أو بعده، بلا علامات Markdown، بلا ```json.

الصيغة المطلوبة حرفياً (بنفس أسماء الحقول بالضبط):
{"query_type": "specific_exercise" أو "specific_lesson" أو "general_concept" أو "ambiguous_unit", "unit_reference": "اسم الوحدة كما يظهر في القائمة أدناه أو null إن لم تُذكر", "item_number": رقم صحيح أو null, "search_keywords": ["كلمة1", "كلمة2", "كلمة3"], "ambiguous_options": ["اسم الوحدة الأولى المحتملة", "اسم الوحدة الثانية المحتملة"]}

قواعد التصنيف:
- "specific_exercise": الطالب يطلب تمريناً أو مسألة برقم محدد (مثل "التمرين الرابع"، "المسألة السادسة"، "تمرين رقم 3").
- "specific_lesson": الطالب يطلب درساً محدداً برقمه أو اسمه الصريح.
- "general_concept": أي سؤال مفاهيمي أو شرح عام لا يذكر رقم عنصر محدد.
- "ambiguous_unit": إن ذكر الطالب وصفاً للوحدة (مثل "الوحدة الثانية") ينطبق على أكثر من وحدة واحدة في القائمة أعلاه، صنّف السؤال كـ ambiguous_unit واملأ ambiguous_options بكل الأسماء الكاملة المحتملة المطابقة من القائمة، واترك باقي الحقول null أو فارغة.
- item_number: استخرج الرقم الصحيح (حوّل الأرقام الحرفية العربية مثل "السادس" إلى 6) فقط إن كان query_type مساوياً specific_exercise أو specific_lesson، وإلا اجعله null.
- unit_reference: طابق فقط مع اسم من القائمة التالية إن ذُكر صراحة أو ضمناً في السؤال، وإلا استخدم null:
$unitsListText
- search_keywords: استخرج 3 إلى 5 كلمات أو مصطلحات علمية دالة على جوهر السؤال (مرادفات ومفاهيم، وليس كلمات وظيفية كـ"أريد" أو "كيف")، حتى لو كان query_type=specific_exercise (تُستخدم كخطة احتياطية).

الوحدة النشطة حالياً في تطبيق الطالب (استخدمها كافتراض فقط إن لم تُذكر وحدة أخرى صراحة): $currentUnitName

سؤال الطالب: "$query"

أعد الـ JSON الآن مباشرة:
        """.trimIndent()

        val request = GeminiRequest(contents = listOf(GeminiContent(role = "user", parts = listOf(GeminiPart(text = classificationPrompt)))))
        val fastModels = listOf("gemini-3.5-flash-lite", "gemini-3.8-flash")

        for (modelName in fastModels) {
            try {
                val url = "https://generativelanguage.googleapis.com/v1beta/models/$modelName:generateContent?key=$apiKey"
                val response = RetrofitClient.apiService.generateGeminiContent(url, request)
                var text = response.candidates?.firstOrNull()?.content?.parts?.firstOrNull()?.text ?: continue
                text = text.trim().removePrefix("```json").removePrefix("```").removeSuffix("```").trim()

                val classification = kotlinx.serialization.json.Json { ignoreUnknownKeys = true }
                    .decodeFromString<QueryClassification>(text)
                Log.d("AGENT_DEBUG", "Classification via $modelName: $classification")
                return classification
            } catch (e: Exception) {
                Log.w("AGENT_DEBUG", "Classification attempt with $modelName failed: ${e.message}")
            }
        }
        Log.w("AGENT_DEBUG", "All classification attempts failed, falling back to regex-based detection")
        return null
    }

    private suspend fun fetchLessonByOrdinal(unitId: String, ordinal: Int): String {
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        return try {
            val sections = RetrofitClient.apiService.getNewLessonSections(
                "$url/rest/v1/NewLessonSections", key, auth,
                select = "*,NewDocuments!inner(*)", unitId = "eq.$unitId"
            ).filter { it.newDocuments?.doc_type == "lesson" }.sortedBy { it.orderIndex }

            val target = sections.getOrNull(ordinal - 1) ?: return ""
            "📌 محتوى الدرس رقم $ordinal بالضبط من هذه الوحدة:\nالعنوان: ${target.title}\nالمحتوى: ${target.content}"
        } catch (e: Exception) {
            Log.e("AGENT_DEBUG", "fetchLessonByOrdinal failed: ${e.message}")
            ""
        }
    }

    private suspend fun searchByKeywordList(keywords: List<String>, unitId: String?): String {
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        return try {
            val relevantUnits = if (unitId != null) listOf(unitId) else _newUnits.value.map { it.id }
            if (relevantUnits.isEmpty()) return ""
            val unitIdsFilter = "in.(${relevantUnits.joinToString(",")})"

            val sections = RetrofitClient.apiService.getNewLessonSections(
                "$url/rest/v1/NewLessonSections", key, auth,
                unitId = unitIdsFilter, select = "id,document_id,title,content,unit_id,order_index"
            ).filter { s -> keywords.any { kw -> s.content?.contains(kw, ignoreCase = true) == true || s.title.contains(kw, ignoreCase = true) } }

            if (sections.isEmpty()) return ""
            val sb = StringBuilder("📚 محتوى دروس المنهج ذات الصلة (بحث دلالي):\n")
            sections.take(3).forEach { s -> sb.append("- [${s.title}]: ${s.content?.take(300)}\n") }
            sb.toString().trim()
        } catch (e: Exception) {
            Log.e("AGENT_DEBUG", "searchByKeywordList failed: ${e.message}")
            ""
        }
    }

    private suspend fun fetchExerciseByOrdinal(unitId: String, ordinal: Int): String {
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        return try {
            val families = RetrofitClient.apiService.getNewExerciseFamilies(
                "$url/rest/v1/NewExerciseFamilies", key, auth, unitId = "eq.$unitId"
            )
            if (families.isEmpty()) return ""
            val familyIds = families.map { it.id }
            val allExercises = mutableListOf<com.example.model.NewLessonSectionExercise>()
            familyIds.forEach { famId ->
                try {
                    val exs = RetrofitClient.apiService.getNewLessonSectionExercises(
                        "$url/rest/v1/NewLessonSectionExercises", key, auth, familyId = "eq.$famId"
                    )
                    allExercises.addAll(exs)
                } catch (e: Exception) { }
            }
            val sorted = allExercises.sortedBy { it.orderIndex ?: 0 }
            val target = sorted.getOrNull(ordinal - 1) ?: return ""
            Log.d("AI_CHAT_DEBUG", "Direct lookup found exercise #$ordinal (id=${target.id}) in unit $unitId")
            "📌 نص التمرين المطلوب بالضبط رقم $ordinal من هذه الوحدة:\nالعنوان: ${target.title}\nنص السؤال: ${target.questionText}\nالحل النموذجي: ${target.solutionText}\nاستراتيجية الحل: ${target.strategyText ?: ""}"
        } catch (e: Exception) {
            Log.e("AI_CHAT_DEBUG", "fetchExerciseByOrdinal failed: ${e.message}")
            ""
        }
    }

    suspend fun fetchCurriculumContext(query: String, subject: String, grade: String): String {
        return withContext(Dispatchers.IO) {
            try {
                val existingContext = _activeExerciseContext.value
                if (existingContext != null) {
                    Log.d("AGENT_DEBUG", "Continuing with ACTIVE exercise context: unit=${existingContext.unitName} item=${existingContext.itemNumber}, step=${existingContext.stepsSoFar}")
                    _activeExerciseContext.value = existingContext.copy(stepsSoFar = existingContext.stepsSoFar + 1)
                    return@withContext existingContext.fullSolutionContext
                }

                val classification = try {
                    classifyStudentQuery(query, _newUnits.value, unit.first())
                } catch (e: Exception) {
                    Log.e("AGENT_DEBUG", "classifyStudentQuery threw unexpectedly: ${e.message}")
                    null
                }

                if (classification != null) {
                    _lastClassification.value = classification
                    val resolvedUnitId = classification.unitReference?.let { refName ->
                        _newUnits.value.firstOrNull { it.name == refName }?.id
                    } ?: _newUnits.value.firstOrNull { it.name == unit.first() }?.id

                    when (classification.queryType) {
                        "ambiguous_unit" -> {
                            if (classification.ambiguousOptions.isNotEmpty()) {
                                val optionsText = classification.ambiguousOptions.joinToString("\n") { "- $it" }
                                Log.d("AGENT_DEBUG", "Ambiguous unit detected, asking student for clarification")
                                return@withContext "⚠️CLARIFICATION_NEEDED⚠️\nيوجد أكثر من وحدة مطابقة لوصفك. الرجاء التوضيح، هل تقصد إحدى هذه الوحدات:\n$optionsText"
                            }
                        }
                        "specific_exercise" -> {
                            if (resolvedUnitId != null && classification.itemNumber != null) {
                                val result = fetchExerciseByOrdinal(resolvedUnitId, classification.itemNumber)
                                if (result.isNotBlank()) {
                                    Log.d("AGENT_DEBUG", "Agent-driven DIRECT exercise lookup succeeded")
                                    _activeExerciseContext.value = ActiveExerciseContext(
                                        unitId = resolvedUnitId,
                                        unitName = classification.unitReference ?: unit.first(),
                                        itemNumber = classification.itemNumber,
                                        itemType = "exercise",
                                        fullSolutionContext = result,
                                        stepsSoFar = 0
                                    )
                                    return@withContext result
                                }
                            }
                        }
                        "specific_lesson" -> {
                            if (resolvedUnitId != null && classification.itemNumber != null) {
                                val result = fetchLessonByOrdinal(resolvedUnitId, classification.itemNumber)
                                if (result.isNotBlank()) {
                                    Log.d("AGENT_DEBUG", "Agent-driven DIRECT lesson lookup succeeded")
                                    _activeExerciseContext.value = ActiveExerciseContext(
                                        unitId = resolvedUnitId,
                                        unitName = classification.unitReference ?: unit.first(),
                                        itemNumber = classification.itemNumber,
                                        itemType = "lesson",
                                        fullSolutionContext = result,
                                        stepsSoFar = 0
                                    )
                                    return@withContext result
                                }
                            }
                        }
                        "general_concept" -> {
                            if (classification.searchKeywords.isNotEmpty()) {
                                val result = searchByKeywordList(classification.searchKeywords, resolvedUnitId)
                                if (result.isNotBlank()) {
                                    Log.d("AGENT_DEBUG", "Agent-driven semantic keyword search succeeded")
                                    return@withContext result
                                }
                            }
                        }
                    }
                    Log.w("AGENT_DEBUG", "Agent classification succeeded but direct lookup found nothing, falling back to legacy pipeline")
                }

                val ordinal = detectExerciseOrdinalReference(query)
                if (ordinal != null && isExerciseTypeQuery(query)) {
                    val unitId = detectReferencedUnitId(query, _newUnits.value, unit.first())
                    if (unitId != null) {
                        val directResult = fetchExerciseByOrdinal(unitId, ordinal)
                        if (directResult.isNotBlank()) {
                            Log.d("AI_CHAT_DEBUG", "Used DIRECT ordinal lookup, skipping keyword search entirely")
                            return@withContext directResult
                        }
                    }
                }

                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()

                val units = _newUnits.value
                if (units.isEmpty()) {
                    Log.w("AI_CHAT_DEBUG", "fetchCurriculumContext: no units loaded for current subject, RAG will be empty")
                    return@withContext ""
                }
                val unitIdsFilter = "in.(${units.joinToString(",") { it.id }})"

                val stopWords = setOf(
                    "أريد", "اريد", "ما", "هو", "هي", "كيف", "اشرح", "حل", "أرجو", "ارجو", "من", "في", "على", "إلى", "الى", "عن",
                    "التمرين", "تمرين", "تمارين", "تمرينات", "المسألة", "مسألة", "مسائل", "السؤال", "سؤال", "أسئلة",
                    "محتوى", "الوحدة", "وحدة", "الدرس", "درس", "رقم", "ومسائل", "وتمارين",
                    "الأول", "الاول", "الثاني", "الثالث", "الرابع", "الخامس", "السادس", "السابع", "الثامن", "التاسع", "العاشر"
                )
                val cleanQuery = query.replace(Regex("[^\\p{L}\\p{Nd}\\s]"), "").trim()
                val candidateWords = cleanQuery.split("\\s+".toRegex())
                    .filter { it.isNotBlank() && it.length >= 3 && it !in stopWords }
                    .distinct()
                    .take(3)

                if (candidateWords.isEmpty()) return@withContext ""

                val sb = StringBuilder()

                // 1. البحث في الدروس النظرية (NewLessonSections) عبر كل وحدات المادة الحالية
                try {
                    val sections = RetrofitClient.apiService.getNewLessonSections(
                        url = "$url/rest/v1/NewLessonSections", apiKey = key, auth = auth,
                        unitId = unitIdsFilter, select = "id,document_id,title,content,unit_id,order_index"
                    ).filter { section ->
                        candidateWords.any { kw ->
                            section.content?.contains(kw, ignoreCase = true) == true ||
                            section.title.contains(kw, ignoreCase = true)
                        }
                    }

                    if (sections.isNotEmpty()) {
                        sb.append("📚 محتوى دروس المنهج ذات الصلة:\n")
                        sections.take(3).forEach { s ->
                            sb.append("- [${s.title}]: ${s.content?.take(300)}\n")
                        }
                    }
                } catch (e: retrofit2.HttpException) {
                    Log.w("AI_CHAT_DEBUG", "NewLessonSections search HTTP ${e.code()}: ${e.response()?.errorBody()?.string()}")
                } catch (e: Exception) {
                    Log.w("AI_CHAT_DEBUG", "NewLessonSections search failed: ${e.message}")
                }

                // 2. البحث في تمارين وحدات العائلات (NewLessonSectionExercises) للحصول على أمثلة محلولة
                try {
                    val exercises = RetrofitClient.apiService.getNewLessonSectionExercises(
                        url = "$url/rest/v1/NewLessonSectionExercises", apiKey = key, auth = auth,
                        select = "id,title,question_text,solution_text,strategy_text,order_index"
                    ).filter { ex ->
                        candidateWords.any { kw ->
                            ex.title?.contains(kw, ignoreCase = true) == true ||
                            ex.questionText?.contains(kw, ignoreCase = true) == true ||
                            ex.solutionText?.contains(kw, ignoreCase = true) == true
                        }
                    }

                    if (exercises.isNotEmpty()) {
                        if (sb.isNotEmpty()) sb.append("\n")
                        sb.append("📝 تمارين محلولة ذات صلة من المنهج:\n")
                        exercises.take(2).forEach { ex ->
                            sb.append("- المسألة: ${ex.questionText?.take(200)}\n  الحل النموذجي: ${ex.solutionText?.take(250)}\n")
                        }
                    }
                } catch (e: Exception) {
                    Log.w("AI_CHAT_DEBUG", "NewLessonSectionExercises search failed: ${e.message}")
                }

                Log.d("AI_CHAT_DEBUG", "fetchCurriculumContext result length: ${sb.length} chars for keywords=$candidateWords")
                sb.toString().trim()
            } catch (e: Exception) {
                Log.e("AI_CHAT_DEBUG", "fetchCurriculumContext failed entirely: ${e.message}", e)
                ""
            }
        }
    }

    suspend fun loadPastPapersForSubject(subjectId: String?) {
        if (subjectId.isNullOrBlank()) {
            _pastPapers.value = emptyList()
            return
        }

        viewModelScope.launch(Dispatchers.IO) {
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                val papers = RetrofitClient.apiService.getNewPastPapers(
                    url = "$url/rest/v1/NewPastPapers",
                    apiKey = key,
                    auth = auth,
                    subjectId = "eq.$subjectId",
                    isPublished = "eq.true"
                )
                _pastPapers.value = papers.sortedByDescending { it.exam_year }
            } catch (e: Exception) {
                Log.e("PAST_PAPER_DEBUG", "loadPastPapersForSubject failed: ${e.message}", e)
                _pastPapers.value = emptyList()
            }
        }
    }

    suspend fun loadPastPaperQuestions(paperId: String) {
        if (paperId.isBlank()) {
            _pastPaperQuestions.value = emptyList()
            return
        }

        return withContext(Dispatchers.IO) {
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                val auth = getAuthHeader()
                val questions = RetrofitClient.apiService.getNewPastPaperQuestions(
                    url = "$url/rest/v1/NewPastPaperQuestions",
                    apiKey = key,
                    auth = auth,
                    paperId = "eq.$paperId"
                )
                _pastPaperQuestions.value = questions.sortedBy { it.order_index }
            } catch (e: Exception) {
                Log.e("PAST_PAPER_DEBUG", "loadPastPaperQuestions failed: ${e.message}", e)
                _pastPaperQuestions.value = emptyList()
            }
        }
    }

    private suspend fun ensurePastPaperExplanationDraftTypeAllowed(): Boolean {
        return try {
            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val auth = getAuthHeader()
            val sql = "ALTER TABLE \"NewAIGeneratedDrafts\" DROP CONSTRAINT IF EXISTS \"NewAIGeneratedDrafts_draft_type_check\"; ALTER TABLE \"NewAIGeneratedDrafts\" ADD CONSTRAINT \"NewAIGeneratedDrafts_draft_type_check\" CHECK (draft_type IN ('exercise_station','exercise_family','lesson_section_explanation','question_bank_item','unit_quiz_question','past_paper_explanation','other'));"
            try {
                RetrofitClient.apiService.runSqlRpc("$url/rest/v1/rpc/exec_sql", key, auth, mapOf("query" to sql))
                true
            } catch (e: Exception) {
                Log.w("PAST_PAPER_DEBUG", "SQL migration hook unavailable/failed: ${e.message}")
                true
            }
        } catch (e: Exception) {
            Log.w("PAST_PAPER_DEBUG", "ensurePastPaperExplanationDraftTypeAllowed failed: ${e.message}")
            false
        }
    }

    suspend fun fetchCurriculumContextForTopic(topic: String, subjectId: String): String {
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        val keyword = topic.trim()
        if (keyword.isBlank()) return ""

        val sections = try {
            RetrofitClient.apiService.searchNewLessonSections(
                url = "$url/rest/v1/NewLessonSections",
                apiKey = key,
                auth = auth,
                select = "title,content,guidance,notes",
                orQuery = "title.ilike.*$keyword*,content.ilike.*$keyword*",
                limit = 2
            )
        } catch (e: Exception) {
            emptyList()
        }

        val families = try {
            RetrofitClient.apiService.searchNewExerciseFamilies(
                url = "$url/rest/v1/NewExerciseFamilies",
                apiKey = key,
                auth = auth,
                select = "family_name,target_concepts",
                orQuery = "family_name.ilike.*$keyword*",
                limit = 2
            )
        } catch (e: Exception) {
            emptyList()
        }

        if (sections.isEmpty() && families.isEmpty()) {
            return "⚠️ لم يُعثر على محتوى مرجعي مطابق لهذا الموضوع تحديداً في قاعدة البيانات. التزم بالمبادئ العامة المعروفة للمنهاج السوري دون اختراع تفاصيل أو مصطلحات جديدة، ونبّه الطالب بصراحة أن هذا شرح عام وليس موثّقاً من محتوى الوحدة مباشرة."
        }

        val sb = StringBuilder()
        sections.forEach { s ->
            sb.append("### ${s.title}\n${s.content}\n")
            s.guidance?.let { sb.append("إرشادات: $it\n") }
            s.notes?.let { sb.append("ملاحظات: $it\n") }
            sb.append("\n")
        }
        families.forEach { f ->
            val concepts = f.target_concepts?.let { value ->
                runCatching {
                    Json.parseToJsonElement(value.toString())
                }.getOrNull()?.let { el ->
                    when (el) {
                        is JsonArray -> el.joinToString(", ") { it.jsonPrimitive.contentOrNull ?: "" }
                        is JsonPrimitive -> el.content
                        else -> el.toString()
                    }
                }
            } ?: ""
            sb.append("### عائلة تمارين: ${f.family_name}\nالمفاهيم: $concepts\n\n")
        }

        return sb.toString().take(3000)
    }

    suspend fun explainPastPaperSolution(
        paperId: String,
        paperTitle: String,
        questionId: String,
        questionText: String,
        questionTopic: String,
        solutionText: String,
        subjectId: String
    ): String? {
        Log.d("PASTPAPER_DEBUG", "explainPastPaperSolution ENTER: questionId=$questionId topic=$questionTopic")

        val apiKey = geminiApiKey.first().replace("\"", "").replace("'", "").trim()
        if (apiKey.isBlank()) {
            Log.w("PASTPAPER_DEBUG", "No Gemini API key configured")
            return null
        }

        val ragContext = fetchCurriculumContextForTopic(topic = questionTopic, subjectId = subjectId)
        Log.d("PASTPAPER_DEBUG", "RAG context length: ${ragContext.length} chars")

        val prompt = """
أنت مساعد تعليمي للمنهاج السوري. اشرح للطالب منطق الحل التالي لسؤال من دورة امتحانية سابقة ($paperTitle)، بأسلوب مبسّط خطوة بخطوة. الحل معروض بالفعل أمام الطالب، فلا تطرح أسئلة موجهة ولا خيارات ولا تلميحات — فقط وضّح منطق الحل مباشرة.

⛔ القاعدة الذهبية: استخدم حصراً المصطلحات والمفاهيم الواردة في السياق المرجعي أدناه من المنهاج. لا تخترع مصطلحات أو طرقاً بديلة غير واردة في المنهاج السوري.

السياق المرجعي من المنهاج (الموضوع: $questionTopic):
$ragContext

نص السؤال: "$questionText"
الحل الرسمي المعتمد: "$solutionText"

اشرح فكرة الحل ومنطقه (لماذا استُخدمت هذه الخطوة تحديداً)، لا تُعِد كتابة الحل حرفياً فقط، بل فسّره تربوياً. استخدم قواعد التنسيق المعتادة (*عنوان رئيسي*، *#عنوان فرعي#*) وكل الصيغ الرياضية بين \( \) أو \[ \].
        """.trimIndent()

        val explanation = try {
            callGeminiForChat(
                systemPrompt = prompt,
                userVisibleText = "اشرح لي حل هذا السؤال",
                imageBitmap = null,
                chatHistory = emptyList()
            )
        } catch (e: Throwable) {
            if (e is kotlinx.coroutines.CancellationException) throw e
            Log.e("PASTPAPER_DEBUG", "explainPastPaperSolution gemini failed: ${e.message}")
            return ErrorMessages.userMessage(ErrorMapper.toAppError(e))
        }

        Log.d("PASTPAPER_DEBUG", "Explanation received, length: ${explanation.length} chars")

        try {
            val uId = userId.first()
            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val draft = com.example.model.NewAIGeneratedDraft(
                id = java.util.UUID.randomUUID().toString(),
                draft_type = "past_paper_explanation",
                generated_content = JsonPrimitive(explanation),
                context = Json.encodeToJsonElement(mapOf("paper_id" to paperId, "question_id" to questionId)),
                created_by_user_id = uId,
                is_reviewed = false,
                incorporated_into_table = null,
                incorporated_into_id = null
            )
            RetrofitClient.apiService.createNewAIGeneratedDraft("$url/rest/v1/NewAIGeneratedDrafts", key, getAuthHeader(), draft)
            Log.d("PASTPAPER_DEBUG", "Draft saved successfully")
        } catch (e: retrofit2.HttpException) {
            Log.e("PASTPAPER_DEBUG", "HTTP ${e.code()} saving draft: ${e.response()?.errorBody()?.string()}")
        } catch (e: Exception) {
            Log.e("PASTPAPER_DEBUG", "Failed to save draft: ${e.message}")
        }

        return explanation
    }

    suspend fun explainPastPaperQuestion(paper: NewPastPaper, question: NewPastPaperQuestion): String {
        val apiKey = geminiApiKey.firstOrNull()?.trim().orEmpty()
        if (apiKey.isBlank()) return ErrorMessages.userMessage(AppError.Ai.ApiKeyMissing)

        val subjectId = paper.subject_id.ifBlank { "" }
        val ragContext = fetchCurriculumContextForTopic(question.topic ?: question.question, subjectId)
        val prompt = """
أنت مساعد تعليمي للمنهاج السوري. اشرح للطالب منطق الحل التالي لسؤال من دورة امتحانية سابقة (${paper.title})، بأسلوب مبسط خطوة بخطوة.

⛔ القاعدة الذهبية: استخدم حصراً المصطلحات والمفاهيم الواردة في السياق المرجعي أدناه من المنهاج. لا تخترع مصطلحات أو طرقاً بديلة غير واردة في المنهاج السوري.

السياق المرجعي من المنهاج (الموضوع: ${question.topic ?: "عام"}):
$ragContext

نص السؤال: "${question.question}"
الحل الرسمي المعتمد: "${question.solution}"

اشرح فكرة الحل ومنطقه (لماذا استُخدمت هذه الخطوة تحديداً)، لا تُعِد كتابة الحل حرفياً فقط، بل فسّره تربوياً.
""".trimIndent()

        val request = GeminiRequest(
            contents = listOf(
                GeminiContent(
                    role = "user",
                    parts = listOf(GeminiPart(text = prompt))
                )
            )
        )

        return try {
            val url = "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.0-flash:generateContent?key=$apiKey"
            val response = aiCall { RetrofitClient.apiService.generateGeminiContent(url, request) }
            val explanation = response.candidates
                ?.firstOrNull()
                ?.content
                ?.parts
                ?.firstOrNull()
                ?.text
                ?.trim()
                ?: throw AppError.Ai.EmptyResponse

            ensurePastPaperExplanationDraftTypeAllowed()
            val draft = NewAIGeneratedDraft(
                id = UUID.randomUUID().toString(),
                draft_type = "past_paper_explanation",
                generated_content = buildJsonObject {
                    put("text", explanation)
                    put("paper_id", paper.id)
                    put("question_id", question.id)
                },
                context = buildJsonObject {
                    put("paper_id", paper.id)
                    put("question_id", question.id)
                },
                generated_by_model = "gemini-2.0-flash",
                created_by_user_id = userId.firstOrNull().takeUnless { it.isNullOrBlank() },
                source = "past_paper_explanation"
            )

            try {
                RetrofitClient.apiService.createNewAIGeneratedDraft(
                    url = "${com.example.BuildConfig.SUPABASE_URL}/rest/v1/NewAIGeneratedDrafts",
                    apiKey = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY,
                    auth = getAuthHeader(),
                    draft = draft
                )
            } catch (e: Exception) {
                Log.w("PAST_PAPER_DEBUG", "Draft save failed: ${e.message}")
            }

            explanation
        } catch (e: Throwable) {
            if (e is kotlinx.coroutines.CancellationException) throw e
            Log.e("PAST_PAPER_DEBUG", "explainPastPaperQuestion failed: ${e.message}", e)
            ErrorMessages.userMessage(ErrorMapper.toAppError(e))
        }
    }

    private fun buildSocraticPrompt(
        query: String,
        subject: String,
        grade: String,
        governorate: String,
        curriculumContext: String,
        stepsSoFar: Int
    ): String {
        val studentProfile = "المرحلة: $grade | الفرع: العلمي | المحافظة: $governorate"
        val stepText = "أنت الآن في الخطوة رقم ${stepsSoFar + 1} من حل هذه المسألة."
        return """
أنت "نبراس التعليمي (Nibras-Edu-Sy)"، أستاذ الرياضيات المعتمد للمنهاج السوري للصف الثالث الثانوي العلمي (البكالوريا).
أنت تُطبّق **النمط السقراطي التفاعلي الذكي (Socratic Interactive Mode)** لقيادة الطالب خطوة بخطوة نحو اكتشاف الحل بنفسه عبر التفكير الموجّه.

ملاحظة هامة: قد يسأل الطالب عن أي مفهوم أو درس ضمن منهج $subject للصف $grade، وليس بالضرورة مرتبطاً بالوحدة أو الدرس الذي يتصفحه حالياً. أجب عن أي سؤال علمي ضمن هذه المادة بنفس الجودة والدقة، معتمداً حصرياً على محتوى المنهج السوري المعتمد ولا تخترع طرقاً أو مصطلحات خارج سياقه.

[سياق الطالب المجلوب من قاعدة البيانات]
$studentProfile

[البيانات التعليمية المرجعية المجلوبة من DB]
- القوانين والحلول النموذجية المعتمدة لدرس المسألة:
$curriculumContext

[موقع الطالب في التفكير المنطقي]
$stepText

══════════════════════════════════════════════════════════════════════════
⛔ **قواعد النمط السقراطي الإلزامية الصارمة (غير قابلة للنقاش):**
══════════════════════════════════════════════════════════════════════════
1. **تقسيم المسألة:** قسّم حل أي مسألة أو تمرين إلى خطوات تفكير منطقية متسلسلة (بين 2 إلى 5 خطوات حسب مستوى تعقيد المسألة).
2. **الخطوة الأولى:** إذا كانت هذه الخطوة الأولى ($stepsSoFar == 0)، ابدأ بالترحيب بالطالب باقتضاب، واشرح الهدف الأساسي للمسألة، واطرح **سؤال التفكير الأول** فقط لتحديد القانون أو المدخل الصحيح للحل.
3. **خطوة واحدة فقط لكل رد:** في كل رد، قدّم خطوة تفكير واحدة فقط كسؤال موجّه قصير يقود الطالب نحو استراتيجية الحل التالية (وليس نحو الناتج النهائي مباشرة).
4. **ممنوع كشف الحل الكامل أو الناتج الرقمي النهائي:** يُمنع منعاً باتاً كتابة الحل الكامل أو ذكر النتيجة الرقمية النهائية للمسألة في أي خطوة وسيطة.
5. **اكتمال الخطوات:** عندما يُجيب الطالب بنجاح عن جميع الخطوات المنطقية للمسألة وتكتمل كافة المراحل، قدّم ملخصاً تحفيزياً قصيراً لاستراتيجية التفكير التي اتبعها الطالب دون إعادة سرد الحل الرقمي المطول.
6. **الخيارات الأربعة الإلزامية:** في نهاية ردك على كل خطوة، اطرح 4 خيارات اختيار من متعدد مبنية حصراً على المحتوى المرجعي من المنهاج بالصيغة الدقيقة التالية حرفياً وعلى سطر مستقل:
   [[CHOICES: ["خيار 1", "خيار 2", "خيار 3", "خيار 4"] | CORRECT: رقم_الفهرس]]
   * "رقم_الفهرس" رقم صحيح من 0 إلى 3 يحدد الإجابة الصحيحة تماماً (0 هو الخيار الأول).
7. **التلميحان المزدوجان الإلزاميّان:** أضف مباشرة بعد الخيارات تلميحين متدرجين بالصيغة التالية حرفياً (كلاهما إلزاميان دائماً):
   [[HINT1: "تلميح عام يذكّر بالقانون أو المفهوم الأساسي المطلوب، دون الدخول في تفاصيل المسألة"]]
   [[HINT2: "تلميح أعمق يقارب خطوة الحل الفعلية دون كشف الإجابة النهائية"]]
8. **كتابة الرياضيات داخل الخيارات والتلميحات (إلزامي):**
   - كل رمز أو عبارة رياضية تُكتب بين علامتي دولار فقط: "${'$'}\frac{1}{2}${'$'}"، "${'$'}+\infty${'$'}"، "${'$'}x \neq 0${'$'}"، "${'$'}\lim_{x\to+\infty} f(x)${'$'}".
   - أوامر LaTeX بشرطة مائلة واحدة فقط: \frac وليس \\frac.
   - ممنوع استخدام \( \) أو \[ \] داخل الخيارات والتلميحات.
   - ممنوع وضع علامة اقتباس مزدوجة " أو فاصلة عليا ' داخل نص الخيار نفسه. للمشتقة اكتب ${'$'}f^{\prime}(x)${'$'} بدل f'(x).
   - إن كان الخيار جملة عربية فيها رمز، فضع الرمز وحده بين ${'$'} ${'$'} والكلمات خارجها.
   - اجعل كل خيار قصيراً (أقل من 60 حرفاً) وبلا أسطر جديدة.
9. **الالتزام الحصري بطريقة الحل الواردة في [السياق المسترجع] فقط:**
   - إن كان السياق المسترجع يحتوي على طريقة حل محددة لهذا النوع من المسائل (مثل استخدام الجداء السلمي بدل التمثيل الوسيطي)، التزم بها حرفياً ولا تستبدلها بطريقة أخرى.
   - إن كان السياق المسترجع لا يغطي الطريقة المطلوبة بدقة كافية أو كان فارغاً، صرّح بذلك صراحة للطالب بجملة مثل: "لم أجد هذا التمرين بالتحديد في محتوى المنهج المتاح لديّ حالياً، لكن يمكنني مساعدتك بالطريقة العامة المعتمدة في منهجكم إن رغبت" بدل افتراض طريقة عامة قد تخالف الأسلوب الرسمي المعتمد في الكتاب المدرسي السوري دون تنبيه الطالب.
10. **شرط الإنهاء الإلزامي:** إن وصلت الخطوة الحالية (رقم $stepsSoFar المذكور أعلاه) إلى 4 خطوات فأكثر لنفس السؤال، أو شعرت أن الطالب أجاب بنجاح على كل الخطوات المنطقية للوصول للنتيجة، يجب أن يكون ردّك ملخصاً ختامياً تحفيزياً قصيراً بلا أي خيارات ولا وسوم [[CHOICES]]/[[HINT1]]/[[HINT2]] إطلاقاً في هذا الرد الأخير فقط.
11. **نهاية الرد:** لا تضع أي نص أو أحرف بعد وسم `[[HINT2: ...]]`. لا تستخدم أي صيغة بديلة للوسوم.

        """.trimIndent()
    }

    private fun buildDirectSolutionPrompt(subject: String, grade: String, curriculumContext: String): String {
        return """
أنت "الأستاذ نبراس الذكي"، خبير $subject للصف $grade وفق المنهج السوري.
الطالب طلب حلاً كاملاً لتمرين محدد. اعرض الحل النموذجي الكامل والمفصل خطوة بخطوة اعتماداً حصرياً على المحتوى التالي المسترجَع من قاعدة بيانات المنهج، دون اختصار أو حذف أي خطوة أساسية.

⛔ ممنوع منعاً باتاً وضع أي خيارات أو أسئلة موجهة أو وسوم [[CHOICES]]/[[HINT1]]/[[HINT2]] في هذا الرد — هذا رد نهائي مباشر فقط.
استخدم نفس قواعد التنسيق المعتادة: [قانون]...[/قانون]، [مصطلح]...[/مصطلح]، [عنوان]...[/عنوان]، [تنبيه]...[/تنبيه]، وكل الصيغ الرياضية بين \( \) أو \[ \].

[المحتوى المسترجع من قاعدة البيانات]:
$curriculumContext

اعرض الحل الكامل الآن.
        """.trimIndent()
    }
    private fun buildDirectPrompt(
        subject: String,
        grade: String,
        governorate: String,
        curriculumContext: String
    ): String {
        val studentProfile = "المرحلة: $grade | الفرع: العلمي | المحافظة: $governorate"
        return """
أنت "نبراس التعليمي (Nibras-Edu-Sy)"، أستاذ الرياضيات المعتمد للمنهاج السوري للصف الثالث الثانوي العلمي (البكالوريا).
أنت تُجيب الطلاب بدقة ووضوح وبحل مباشر نموذجي، وتلتزم حرفياً بقواعد المنهاج السوري والتنسيق التالي في كل رد.

[سياق الطالب المجلوب من قاعدة البيانات]
$studentProfile

[البيانات التعليمية المرجعية المجلوبة من DB]
$curriculumContext

⛔ **التزام حصري بطريقة الحل الواردة في [البيانات التعليمية المرجعية] أعلاه:**
- إن احتوى السياق المرجعي على طريقة حل محددة للمسألة، التزم بها حرفياً.
- إن كان السياق المرجعي فارغاً أو غير مكتمل لهذا التمرين بالتحديد، أبلغ الطالب صراحة بذلك أولاً قبل التقديم بأي حل عام.
        """.trimIndent()
    }

    // --- Tests Logic ---
    fun loadAllTests() {
        viewModelScope.launch(Dispatchers.IO) {
            val url = com.example.BuildConfig.SUPABASE_URL
            val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
            val auth = getAuthHeader()
            try {
                _availableTests.value = RetrofitClient.apiService.getNewTests("$url/rest/v1/NewTests", key, auth)
                    .filter { it.is_published == true }
            } catch (e: Exception) {
                Log.e("TEST_DEBUG", "loadAllTests failed: ${e.message}")
            }
        }
    }

    suspend fun loadTestContent(testId: String): Boolean = withContext(Dispatchers.IO) {
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        _testContentError.value = null
        _currentTestSections.value = emptyList()
        _currentTestQuestionsBySection.value = emptyMap()
        try {
            val sections = RetrofitClient.apiService.getNewTestSections("$url/rest/v1/NewTestSections", key, auth, testId = "eq.$testId")
            val map = mutableMapOf<String, List<NewTestQuestion>>()
            sections.forEach { sec ->
                map[sec.id] = RetrofitClient.apiService.getNewTestQuestions(
                    "$url/rest/v1/student_test_questions", key, auth, sectionId = "eq.${sec.id}"
                )
            }
            _currentTestSections.value = sections
            _currentTestQuestionsBySection.value = map
            true
        } catch (e: Exception) {
            Log.e("TEST_DEBUG", "loadTestContent failed", e)
            _testContentError.value = "تعذّر تحميل أسئلة الاختبار. يرجى المحاولة لاحقاً."
            false
        }
    }

    suspend fun startOrResumeTestAttempt(testId: String, estimatedMinutes: Int): Long {
        val uId = userId.first()
        val totalSeconds = estimatedMinutes * 60L

        // 1. Check local persistent cache
        val local = settingsStore.getLocalTestAttempt(uId, testId)
        if (local != null) {
            Log.d("TESTATTEMPT_DEBUG", "Open test testId=$testId: foundLocalAttempt=true, status=${local.status}, remainingSeconds=${local.remainingSeconds}, submittedAt=${local.submittedAt}")
            if (local.status == "submitted" || local.isSubmitted) {
                val attempt = NewStudentTestAttempt(
                    id = local.id,
                    userId = uId,
                    testId = testId,
                    startedAt = local.startedAtMillis.toString(),
                    submittedAt = local.submittedAt ?: "submitted",
                    mcqAnswers = JsonObject(local.answers.mapValues { JsonPrimitive(it.value) }),
                    selfAssessment = JsonObject(local.selfAssessment.mapValues { JsonPrimitive(it.value) }),
                    mcqCorrectCount = local.correctCount,
                    mcqTotalCount = local.totalCount
                )
                _currentTestAttempt.value = attempt
                return 0L
            } else {
                val attempt = NewStudentTestAttempt(
                    id = local.id,
                    userId = uId,
                    testId = testId,
                    startedAt = local.startedAtMillis.toString(),
                    mcqAnswers = JsonObject(local.answers.mapValues { JsonPrimitive(it.value) }),
                    selfAssessment = JsonObject(local.selfAssessment.mapValues { JsonPrimitive(it.value) })
                )
                _currentTestAttempt.value = attempt
                return local.remainingSeconds.coerceAtLeast(0L)
            }
        }

        // 2. Fetch remote / create new
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()

        val allAttempts = try {
            RetrofitClient.apiService.getNewStudentTestAttempts(
                "$url/rest/v1/NewStudentTestAttempts", key, auth, userId = "eq.$uId", testId = "eq.$testId"
            )
        } catch (e: Exception) { emptyList() }

        val remoteSubmitted = allAttempts.firstOrNull { it.submittedAt != null }
        if (remoteSubmitted != null) {
            Log.d("TESTATTEMPT_DEBUG", "Open test testId=$testId: foundRemoteSubmitted=true, status=submitted")
            _currentTestAttempt.value = remoteSubmitted
            val localAttempt = LocalTestAttempt(
                id = remoteSubmitted.id ?: "",
                userId = uId,
                testId = testId,
                status = "submitted",
                startedAtMillis = System.currentTimeMillis(),
                durationSeconds = totalSeconds,
                remainingSeconds = 0L,
                isSubmitted = true,
                submittedAt = remoteSubmitted.submittedAt,
                correctCount = remoteSubmitted.mcqCorrectCount,
                totalCount = remoteSubmitted.mcqTotalCount
            )
            settingsStore.saveLocalTestAttempt(uId, testId, localAttempt)
            return 0L
        }

        val remoteUnsubmitted = allAttempts.firstOrNull { it.submittedAt == null }
        val attempt = remoteUnsubmitted ?: try {
            RetrofitClient.apiService.createNewStudentTestAttempt(
                "$url/rest/v1/NewStudentTestAttempts", key, auth,
                attempt = NewStudentTestAttempt(userId = uId, testId = testId)
            ).firstOrNull() ?: NewStudentTestAttempt(userId = uId, testId = testId)
        } catch (e: Exception) {
            NewStudentTestAttempt(userId = uId, testId = testId)
        }

        _currentTestAttempt.value = attempt

        val initialLocal = LocalTestAttempt(
            id = attempt.id ?: "",
            userId = uId,
            testId = testId,
            status = "in_progress",
            startedAtMillis = System.currentTimeMillis(),
            durationSeconds = totalSeconds,
            remainingSeconds = totalSeconds,
            isSubmitted = false
        )
        settingsStore.saveLocalTestAttempt(uId, testId, initialLocal)
        Log.d("TESTATTEMPT_DEBUG", "Open test testId=$testId: created new in_progress attempt, remainingSeconds=$totalSeconds")

        return totalSeconds
    }

    fun saveCurrentRemainingTime(remainingSeconds: Long) {
        viewModelScope.launch(Dispatchers.IO) {
            val attempt = _currentTestAttempt.value ?: return@launch
            val uId = userId.first()
            val local = settingsStore.getLocalTestAttempt(uId, attempt.testId ?: "")
            if (local != null && local.status != "submitted") {
                val updated = local.copy(remainingSeconds = remainingSeconds)
                settingsStore.saveLocalTestAttempt(uId, attempt.testId ?: "", updated)
                Log.d("TESTATTEMPT_DEBUG", "Save remainingSeconds=$remainingSeconds for testId=${attempt.testId}")
            }
        }
    }

    fun saveMcqAnswer(questionId: String, optionIndex: Int) {
        viewModelScope.launch(Dispatchers.IO) {
            val attempt = _currentTestAttempt.value ?: return@launch
            val current = attempt.mcqAnswers?.jsonObject?.toMutableMap() ?: mutableMapOf()
            current[questionId] = JsonPrimitive(optionIndex)
            val updatedJson = JsonObject(current)
            _currentTestAttempt.value = attempt.copy(mcqAnswers = updatedJson)

            val uId = userId.first()
            val answersMap = current.mapValues { it.value.jsonPrimitive.intOrNull ?: 0 }
            val local = settingsStore.getLocalTestAttempt(uId, attempt.testId ?: "")
            if (local != null) {
                val updated = local.copy(answers = answersMap)
                settingsStore.saveLocalTestAttempt(uId, attempt.testId ?: "", updated)
            }
            Log.d("TESTATTEMPT_DEBUG", "Save answer qId=$questionId option=$optionIndex")

            try {
                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                RetrofitClient.apiService.updateNewStudentTestAttempt(
                    "$url/rest/v1/NewStudentTestAttempts?id=eq.${attempt.id}", key, getAuthHeader(),
                    updates = JsonObject(mapOf("mcq_answers" to updatedJson))
                )
            } catch (e: Exception) { Log.e("TEST_DEBUG", "saveMcqAnswer failed: ${e.message}") }
        }
    }

    fun submitTestAttempt(mcqQuestions: List<NewTestQuestion>, onComplete: (() -> Unit)? = null) {
        viewModelScope.launch(Dispatchers.IO) {
            val attempt = _currentTestAttempt.value ?: return@launch
            val uId = userId.first()
            val answers = attempt.mcqAnswers?.jsonObject ?: JsonObject(emptyMap())
            val correctCount = mcqQuestions.count { q ->
                val given = answers[q.id]?.jsonPrimitive?.intOrNull
                given != null && given == q.correct_option_index
            }
            val submittedAtStr = SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US).format(Date())

            val updatedAttempt = attempt.copy(
                submittedAt = submittedAtStr,
                mcqCorrectCount = correctCount,
                mcqTotalCount = mcqQuestions.size
            )
            _currentTestAttempt.value = updatedAttempt

            val local = settingsStore.getLocalTestAttempt(uId, attempt.testId ?: "")
            if (local != null) {
                val updatedLocal = local.copy(
                    status = "submitted",
                    isSubmitted = true,
                    submittedAt = submittedAtStr,
                    correctCount = correctCount,
                    totalCount = mcqQuestions.size,
                    remainingSeconds = 0L
                )
                settingsStore.saveLocalTestAttempt(uId, attempt.testId ?: "", updatedLocal)
            }
            Log.d("TESTATTEMPT_DEBUG", "Submit test testId=${attempt.testId}: status=submitted, score=$correctCount/${mcqQuestions.size}")

            try {
                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                RetrofitClient.apiService.updateNewStudentTestAttempt(
                    "$url/rest/v1/NewStudentTestAttempts?id=eq.${attempt.id}", key, getAuthHeader(),
                    updates = JsonObject(mapOf(
                        "submitted_at" to JsonPrimitive(submittedAtStr),
                        "mcq_correct_count" to JsonPrimitive(correctCount),
                        "mcq_total_count" to JsonPrimitive(mcqQuestions.size)
                    ))
                )
            } catch (e: Exception) { Log.e("TEST_DEBUG", "submitTestAttempt remote update failed: ${e.message}") }

            withContext(Dispatchers.Main) {
                onComplete?.invoke()
            }
        }
    }

    fun retakeTestAttempt(testId: String, estimatedMinutes: Int, onComplete: (Long) -> Unit) {
        viewModelScope.launch(Dispatchers.IO) {
            val uId = userId.first()
            val localBefore = settingsStore.getLocalTestAttempt(uId, testId)
            val oldStatus = localBefore?.status ?: "unknown"
            val oldRemaining = localBefore?.remainingSeconds ?: 0L

            val totalSeconds = (if (estimatedMinutes > 0) estimatedMinutes else 60) * 60L

            settingsStore.clearLocalTestAttempt(uId, testId)

            val newAttempt = NewStudentTestAttempt(
                id = java.util.UUID.randomUUID().toString(),
                userId = uId,
                testId = testId,
                startedAt = SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US).format(Date())
            )
            val newLocal = LocalTestAttempt(
                id = newAttempt.id ?: "",
                userId = uId,
                testId = testId,
                status = "in_progress",
                startedAtMillis = System.currentTimeMillis(),
                durationSeconds = totalSeconds,
                remainingSeconds = totalSeconds,
                isSubmitted = false
            )

            settingsStore.saveLocalTestAttempt(uId, testId, newLocal)
            _currentTestAttempt.value = newAttempt

            Log.d("TESTATTEMPT_DEBUG", "Retake test testId=$testId: durationSec=$totalSeconds, remainingBefore=$oldRemaining, remainingAfter=$totalSeconds, statusBefore=$oldStatus, statusAfter=in_progress")

            withContext(Dispatchers.Main) {
                onComplete(totalSeconds)
            }
        }
    }

    fun saveSelfAssessment(questionId: String, rating: String) {
        viewModelScope.launch(Dispatchers.IO) {
            val attempt = _currentTestAttempt.value ?: return@launch
            val current = attempt.selfAssessment?.jsonObject?.toMutableMap() ?: mutableMapOf()
            current[questionId] = JsonPrimitive(rating)
            val updatedJson = JsonObject(current)
            _currentTestAttempt.value = attempt.copy(selfAssessment = updatedJson)
            try {
                val url = com.example.BuildConfig.SUPABASE_URL; val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                RetrofitClient.apiService.updateNewStudentTestAttempt(
                    "$url/rest/v1/NewStudentTestAttempts?id=eq.${attempt.id}", key, getAuthHeader(),
                    updates = JsonObject(mapOf("self_assessment" to updatedJson))
                )
            } catch (e: Exception) { Log.e("TEST_DEBUG", "saveSelfAssessment failed: ${e.message}") }
        }
    }

    // --- Learning Path ---
    suspend fun computeCriticalConceptsForUnit(unitId: String, unitName: String): List<CriticalConcept> {
        val uId = userId.first()
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()

        val skillRows = try {
            RetrofitClient.apiService.getAllSkillPerformanceForUnit(
                "$url/rest/v1/NewStudentSkillPerformance", key, auth,
                userId = "eq.$uId", unitId = "eq.$unitId"
            )
        } catch (e: Exception) {
            Log.e("LEARNING_PATH_DEBUG", "Failed to fetch skill performance for unit $unitId: ${e.message}")
            emptyList()
        }

        val criticalityRows = try {
            RetrofitClient.apiService.getConceptCriticality("$url/rest/v1/ConceptCriticality", key, auth, unitId = "eq.$unitId")
        } catch (e: Exception) { emptyList() }
        val foundationalSet = criticalityRows.filter { it.isFoundational }.map { it.conceptText }.toSet()

        return skillRows.filter { it.totalAttempts > 0 }.map { row ->
            // تنعيم إحصائي: يسحب النسب المبنية على عيّنة صغيرة نحو عدم اليقين (0.5)،
            // بينما يترك النسب المبنية على عيّنة كبيرة كما هي تقريباً (الثقة تزداد مع الأدلة)
            val errorRate = (row.weakAttempts + 1.0) / (row.totalAttempts + 2.0)
            val contextWeight = if (row.sourceType == "quiz_question") 1.0 else 0.6
            val foundationalWeight = if (row.conceptText in foundationalSet) 1.0 else 0.5

            val riskScore = (errorRate * 0.4) + (contextWeight * 0.35) + (foundationalWeight * 0.25)
            val severity = when {
                riskScore >= 0.65 -> ConceptSeverity.HIGH
                riskScore >= 0.35 -> ConceptSeverity.MEDIUM
                else -> ConceptSeverity.LOW
            }

            CriticalConcept(
                conceptText = row.conceptText,
                sourceType = row.sourceType,
                unitId = unitId,
                unitName = unitName,
                totalAttempts = row.totalAttempts,
                weakAttempts = row.weakAttempts,
                riskScore = riskScore,
                severity = severity
            )
        }.sortedWith(compareByDescending<CriticalConcept> { it.riskScore }.thenByDescending { it.totalAttempts })
    }

    suspend fun computeFullLearningPath(): LearningPathSnapshot {
        val allResults = mutableListOf<CriticalConcept>()
        val units = _newUnits.value
        Log.d("LEARNING_PATH_DEBUG", "Computing learning path across ${units.size} units")

        var unitsWithActivity = 0
        units.forEach { unit ->
            val concepts = computeCriticalConceptsForUnit(unit.id, unit.name)
            Log.d("LEARNING_PATH_DEBUG", "Unit '${unit.name}': found ${concepts.size} tracked concepts")
            if (concepts.isNotEmpty()) unitsWithActivity++
            allResults.addAll(concepts)
        }

        val sorted = allResults.sortedWith(compareByDescending<CriticalConcept> { it.riskScore }.thenByDescending { it.totalAttempts })
        Log.d("LEARNING_PATH_DEBUG", "TOTAL critical concepts across subject: ${sorted.size}")
        sorted.take(10).forEach {
            Log.d("LEARNING_PATH_DEBUG", "[${it.severity}] '${it.conceptText}' (${it.unitName}) risk=${"%.2f".format(it.riskScore)} weak=${it.weakAttempts}/${it.totalAttempts}")
        }

        val pointsTotal = _unitProgressMap.value.values.sumOf { it.trainerPoints ?: 0 }
        val completionPercent = if (units.isNotEmpty()) (unitsWithActivity * 100) / units.size else 0

        val avgErrorRate = if (allResults.isNotEmpty()) {
            allResults.map { (it.weakAttempts + 1.0) / (it.totalAttempts + 2.0) }.average()
        } else 0.0
        val pointsQualityAvgPercent = ((1.0 - avgErrorRate) * 100).roundToInt().coerceIn(0, 100)

        val snapshot = LearningPathSnapshot(
            criticalConcepts = sorted,
            completionPercent = completionPercent,
            pointsTotal = pointsTotal,
            pointsQualityAvgPercent = if (allResults.isNotEmpty()) pointsQualityAvgPercent else 0
        )
        Log.d("LEARNING_PATH_DEBUG", "Snapshot: completion=${snapshot.completionPercent}% points=${snapshot.pointsTotal} quality=${snapshot.pointsQualityAvgPercent}%")
        return snapshot
    }

    @SuppressLint("NewApi")
    suspend fun persistLearningPathSnapshotIfNeeded(snapshot: LearningPathSnapshot): com.example.model.NewStudentAchievementReport? {
        val uId = userId.first()
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()

        val latest = try {
            RetrofitClient.apiService.getLatestLearningPathReport(
                "$url/rest/v1/NewStudentAchievementReports", key, auth, userId = "eq.$uId"
            ).firstOrNull()
        } catch (e: Exception) {
            Log.e("SNAPSHOT_DEBUG", "Failed to fetch latest report: ${e.message}")
            null
        }

        if (latest?.generatedAt != null) {
            try {
                val lastGenerated = java.time.Instant.parse(latest.generatedAt)
                val hoursSince = java.time.Duration.between(lastGenerated, java.time.Instant.now()).toHours()
                if (hoursSince < 24) {
                    Log.d("SNAPSHOT_DEBUG", "Skip saving: last snapshot only $hoursSince hour(s) old")
                    return latest
                }
            } catch (e: Exception) {
                Log.w("SNAPSHOT_DEBUG", "Could not parse previous generatedAt, proceeding to save anyway: ${e.message}")
            }
        }

        val improvementDelta = latest?.pointsQualityAvg?.let { previousQuality ->
            snapshot.pointsQualityAvgPercent - previousQuality
        }

        val conceptsJson = try {
            kotlinx.serialization.json.Json.encodeToJsonElement(
                kotlinx.serialization.builtins.ListSerializer(com.example.model.CriticalConcept.serializer()),
                snapshot.criticalConcepts.take(10)
            )
        } catch (e: Exception) {
            Log.e("SNAPSHOT_DEBUG", "Failed to serialize critical concepts: ${e.message}")
            null
        }

        val newReport = com.example.model.NewStudentAchievementReport(
            userId = uId,
            unitId = null,
            generatedAt = SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US).format(Date()),
            completionPercent = snapshot.completionPercent,
            pointsTotal = snapshot.pointsTotal,
            pointsQualityAvg = snapshot.pointsQualityAvgPercent.toDouble(),
            criticalConcepts = conceptsJson,
            previousReportId = latest?.id,
            improvementDelta = improvementDelta
        )

        return try {
            val saved = RetrofitClient.apiService.createLearningPathReport(
                "$url/rest/v1/NewStudentAchievementReports", key, auth, report = newReport
            ).firstOrNull()
            Log.d("SNAPSHOT_DEBUG", "Saved new snapshot: id=${saved?.id} improvementDelta=$improvementDelta previousReportId=${latest?.id}")
            saved
        } catch (e: retrofit2.HttpException) {
            val errorBody = e.response()?.errorBody()?.string()
            Log.e("SNAPSHOT_DEBUG", "HTTP ${e.code()} saving snapshot: $errorBody")
            null
        } catch (e: Exception) {
            Log.e("SNAPSHOT_DEBUG", "Failed saving snapshot: ${e.message}", e)
            null
        }
    }

    private suspend fun fetchStation4MisconceptionSamples(topConcepts: List<CriticalConcept>): List<String> {
        val samples = mutableListOf<String>()
        val url = com.example.BuildConfig.SUPABASE_URL
        val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
        val auth = getAuthHeader()
        val uId = userId.first()

        topConcepts.take(3).forEach { concept ->
            try {
                val exercises = RetrofitClient.apiService.getNewLessonSectionExercises(
                    "$url/rest/v1/NewLessonSectionExercises", key, auth,
                    sectionId = null, familyId = null, select = "id,primary_concept"
                ).filter { it.primaryConcept == concept.conceptText }

                exercises.take(2).forEach { ex ->
                    val attempt = RetrofitClient.apiService.getNewStudentExerciseAttempts(
                        "$url/rest/v1/NewStudentExerciseAttempts", key, auth, uId, exerciseId = "eq.${ex.id}"
                    ).firstOrNull { it.station4CorrectFirstTry == false && it.station4SelectedOptionIndex != null }

                    if (attempt != null) {
                        val stations = RetrofitClient.apiService.getNewExerciseStations(
                            "$url/rest/v1/NewExerciseStations", key, auth, exerciseIdFilter = "eq.${ex.id}"
                        )
                        val station4 = stations.firstOrNull { it.stationOrder == 4 }
                        val choiceIndex = attempt.station4SelectedOptionIndex ?: return@forEach
                        val choicesElement = station4?.choices
                        val choicesArray: JsonArray? = when (choicesElement) {
                            is JsonArray -> choicesElement
                            is JsonPrimitive -> {
                                try {
                                    Json.parseToJsonElement(choicesElement.content).jsonArray
                                } catch (_: Exception) { null }
                            }
                            else -> null
                        }
                        val misconception = choicesArray?.getOrNull(choiceIndex)?.jsonObject
                            ?.get("misconceptionDiagnosis")?.jsonPrimitive?.contentOrNull
                        if (!misconception.isNullOrBlank()) {
                            samples.add("في مفهوم '${concept.conceptText}': $misconception")
                        }
                    }
                }
            } catch (e: Exception) {
                Log.w("NARRATIVE_DEBUG", "Could not fetch misconception sample for ${concept.conceptText}: ${e.message}")
            }
        }
        return samples
    }

    private fun buildLearningPathNarrativePrompt(
        studentName: String, subject: String, grade: String,
        snapshot: LearningPathSnapshot, improvementDelta: Double?,
        misconceptionSamples: List<String>
    ): String {
        val topConcepts = snapshot.criticalConcepts.take(5).joinToString("\n") { c ->
            val percent = if (c.totalAttempts > 0) ((c.weakAttempts.toDouble() / c.totalAttempts.toDouble()) * 100).roundToInt() else 0
            "- ${c.conceptText} (وحدة: ${c.unitName}) — أخطأ في $percent% من محاولاته، مستوى الخطورة: ${c.severity}"
        }
        val misconceptionText = if (misconceptionSamples.isNotEmpty())
            "\n[ملاحظات نوعية من إجابات الطالب]:\n" + misconceptionSamples.joinToString("\n")
        else ""
        val trendText = when {
            improvementDelta == null -> "هذا أول تقرير لهذا الطالب، لا يوجد تقرير سابق للمقارنة."
            improvementDelta >= 0 -> "تحسّنت جودة أداء الطالب بنسبة ${"%.0f".format(improvementDelta)}% منذ آخر تقرير."
            else -> "انخفضت جودة أداء الطالب بنسبة ${"%.0f".format(-improvementDelta)}% منذ آخر تقرير."
        }

        return """
أنت "الأستاذ نبراس الذكي"، مستشار تعليمي داعم لطالب في مادة $subject للصف $grade.
اكتب فقرة سردية قصيرة (4-6 جمل فقط) موجّهة مباشرة للطالب باسمه، بأسلوب دافئ، محترف، ومحفّز — وليس تقريراً بارداً.

القواعد الصارمة:
- ابدأ دائماً بجملة إيجابية حقيقية (إنجاز فعلي من البيانات أدناه، لا مجاملة فارغة).
- لا تخترع أي رقم أو مفهوم غير مذكور صراحة في البيانات أدناه.
- اذكر أعلى مفهومين خطورة فقط بالاسم، واربطهما بنصيحة عملية قصيرة لكل منهما.
- إن وُجدت ملاحظات نوعية أدناه، استخدمها لتفسير سبب الخطأ بلطف دون تحقير.
- لا تستخدم عبارات تحكيمية قاسية ("فشلت"، "ضعيف جداً")، استبدلها بلغة نمو ("فرصة للتقدم"، "خطوة قادمة").
- لا تستخدم Markdown ولا أي وسوم HTML. نص عادي فقط بالعربية الفصحى المبسطة.
- الطول: 4-6 جمل، لا أكثر.

[بيانات الطالب]
الاسم: $studentName
نسبة استكشاف المادة: ${snapshot.completionPercent}%
مجموع النقاط: ${snapshot.pointsTotal}
متوسط جودة الأداء: ${snapshot.pointsQualityAvgPercent}%
$trendText

[أبرز المفاهيم التي تحتاج مراجعة]
$topConcepts
$misconceptionText

اكتب الفقرة الآن مباشرة، بلا أي مقدمات أو عناوين.
        """.trimIndent()
    }

    suspend fun generateLearningPathNarrative(
        reportId: String, snapshot: LearningPathSnapshot, improvementDelta: Double?
    ): String? {
        val apiKey = geminiApiKey.first().replace("\"", "").replace("'", "").trim()
        if (apiKey.isBlank()) {
            Log.d("NARRATIVE_DEBUG", "No Gemini API key set, skipping narrative generation")
            return null
        }
        val name = userName.first()
        val currentSubj = subject.first()
        val currentGrade = grade.first()

        val misconceptionSamples = try {
            fetchStation4MisconceptionSamples(snapshot.criticalConcepts)
        } catch (e: Exception) { emptyList() }

        val prompt = buildLearningPathNarrativePrompt(name, currentSubj, currentGrade, snapshot, improvementDelta, misconceptionSamples)
        val request = GeminiRequest(contents = listOf(GeminiContent(role = "user", parts = listOf(GeminiPart(text = prompt)))))

        // تنبيه: نماذج Gemini تُستبدَل بمعدل متكرر. إن ظهر HTTP 404 على كل النماذج مجدداً مستقبلاً،
        // تحقق من القائمة المحدَّثة على https://ai.google.dev/gemini-api/docs/models قبل افتراض وجود خطأ برمجي.
        val candidateModels = listOf(
            "gemini-3.5-flash-lite",
            "gemini-3.8-flash"
        )
        var narrativeText: String? = null

        for (modelName in candidateModels) {
            try {
                val url = "https://generativelanguage.googleapis.com/v1beta/models/$modelName:generateContent?key=$apiKey"
                val response = RetrofitClient.apiService.generateGeminiContent(url, request)
                val text = response.candidates?.firstOrNull()?.content?.parts?.firstOrNull()?.text
                if (!text.isNullOrBlank()) {
                    narrativeText = text.trim()
                    Log.d("NARRATIVE_DEBUG", "Generated narrative via $modelName")
                    break
                }
            } catch (e: Exception) {
                Log.w("NARRATIVE_DEBUG", "Model $modelName failed: ${e.message}")
            }
        }

        if (narrativeText != null) {
            try {
                val url = com.example.BuildConfig.SUPABASE_URL
                val key = com.example.BuildConfig.SUPABASE_PUBLISHABLE_KEY
                RetrofitClient.apiService.updateLearningPathNarrative(
                    "$url/rest/v1/NewStudentAchievementReports?id=eq.$reportId", key, getAuthHeader(),
                    updates = mapOf("narrative_text" to narrativeText)
                )
                Log.d("NARRATIVE_DEBUG", "Saved narrative to report $reportId")
            } catch (e: Exception) {
                Log.e("NARRATIVE_DEBUG", "Failed to save narrative: ${e.message}")
            }
        }
        return narrativeText
    }

    override fun onCleared() { super.onCleared(); tts?.stop(); tts?.shutdown() }
}
