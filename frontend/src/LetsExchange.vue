<template>
  <div class="lets">
    <p class="intro">
      Взаимный обмен ресурсами и услугами по принципу
      <strong>LETS</strong> (Local Exchange Trading System): вместо денег
      участники используют общий счётный кредит сообщества. Баланс каждого
      участника — это сумма полученных им кредитов минус сумма отданных, и
      сумма всех балансов сообщества всегда равна нулю.
    </p>

    <nav class="tabs">
      <button
        v-for="tab in tabs"
        :key="tab.id"
        type="button"
        :class="['tab', { active: activeTab === tab.id }]"
        @click="activeTab = tab.id"
      >
        {{ tab.label }}
      </button>
    </nav>

    <!-- MEMBERS -->
    <section v-show="activeTab === 'members'" class="block">
      <h2>Участники</h2>
      <form class="row" @submit.prevent="createMember">
        <input v-model="memberForm.name" placeholder="Имя *" required />
        <input v-model="memberForm.contact" placeholder="Контакт (@username, телефон)" />
        <input v-model="memberForm.bio" placeholder="О себе" />
        <input
          v-model="memberForm.telegram_user_id"
          placeholder="Telegram ID (опц.)"
          type="number"
        />
        <button type="submit" :disabled="membersBusy">Добавить участника</button>
      </form>
      <p v-if="memberError" class="error">{{ memberError }}</p>

      <div class="row">
        <input v-model="memberSearch" placeholder="Поиск участников" @input="reloadMembers" />
      </div>

      <div class="cards">
        <div
          v-for="member in members"
          :key="member.id"
          :class="['card', { selected: member.id === selectedMemberId }]"
          @click="selectMember(member.id)"
        >
          <div class="card-title">{{ member.name }}</div>
          <div class="card-meta">
            <span v-if="member.contact">{{ member.contact }}</span>
            <span :class="['balance', balanceClass(member.balance)]">
              {{ formatBalance(member.balance) }}
            </span>
          </div>
          <div v-if="member.bio" class="card-desc">{{ member.bio }}</div>
        </div>
        <div v-if="!members.length && !membersBusy" class="empty">Участников пока нет</div>
      </div>
      <button v-if="membersNextOffset !== null" type="button" @click="loadMoreMembers">
        Показать ещё
      </button>
    </section>

    <!-- OFFERS -->
    <section v-show="activeTab === 'offers'" class="block">
      <h2>Предложения (что можно получить)</h2>
      <form class="row" @submit.prevent="createOffer">
        <select v-model="offerForm.member_id" required>
          <option value="" disabled>Кто предлагает *</option>
          <option v-for="m in members" :key="m.id" :value="m.id">{{ m.name }}</option>
        </select>
        <input v-model="offerForm.title" placeholder="Название *" required />
        <input v-model="offerForm.category" placeholder="Категория" />
        <input v-model="offerForm.price" placeholder="Цена в кредитах" type="number" step="0.01" />
        <input v-model="offerForm.description" placeholder="Описание" />
        <button type="submit" :disabled="offersBusy">Добавить предложение</button>
      </form>
      <p v-if="offerError" class="error">{{ offerError }}</p>

      <div class="row">
        <input v-model="offerSearch" placeholder="Поиск предложений" @input="reloadOffers" />
        <input v-model="offerCategory" placeholder="Фильтр по категории" @input="reloadOffers" />
      </div>

      <div class="cards">
        <div v-for="offer in offers" :key="offer.id" class="card">
          <div class="card-title">
            {{ offer.title }}
            <span v-if="offer.price !== null" class="price">{{ offer.price }} кр.</span>
          </div>
          <div class="card-meta">
            <span>{{ offer.member_name }}</span>
            <span v-if="offer.category" class="tag">{{ offer.category }}</span>
          </div>
          <div v-if="offer.description" class="card-desc">{{ offer.description }}</div>
          <div class="card-actions">
            <button type="button" @click="startExchange({ offer })">Обменяться</button>
            <button type="button" class="danger" @click="removeOffer(offer.id)">Удалить</button>
          </div>
        </div>
        <div v-if="!offers.length && !offersBusy" class="empty">Предложений пока нет</div>
      </div>
      <button v-if="offersNextOffset !== null" type="button" @click="loadMoreOffers">
        Показать ещё
      </button>
    </section>

    <!-- WANTS -->
    <section v-show="activeTab === 'wants'" class="block">
      <h2>Запросы (что нужно)</h2>
      <form class="row" @submit.prevent="createWant">
        <select v-model="wantForm.member_id" required>
          <option value="" disabled>Кому нужно *</option>
          <option v-for="m in members" :key="m.id" :value="m.id">{{ m.name }}</option>
        </select>
        <input v-model="wantForm.title" placeholder="Название *" required />
        <input v-model="wantForm.category" placeholder="Категория" />
        <input v-model="wantForm.description" placeholder="Описание" />
        <button type="submit" :disabled="wantsBusy">Добавить запрос</button>
      </form>
      <p v-if="wantError" class="error">{{ wantError }}</p>

      <div class="row">
        <input v-model="wantSearch" placeholder="Поиск запросов" @input="reloadWants" />
        <input v-model="wantCategory" placeholder="Фильтр по категории" @input="reloadWants" />
      </div>

      <div class="cards">
        <div v-for="want in wants" :key="want.id" class="card">
          <div class="card-title">{{ want.title }}</div>
          <div class="card-meta">
            <span>{{ want.member_name }}</span>
            <span v-if="want.category" class="tag">{{ want.category }}</span>
          </div>
          <div v-if="want.description" class="card-desc">{{ want.description }}</div>
          <div class="card-actions">
            <button type="button" @click="startExchange({ want })">Помочь</button>
            <button type="button" class="danger" @click="removeWant(want.id)">Удалить</button>
          </div>
        </div>
        <div v-if="!wants.length && !wantsBusy" class="empty">Запросов пока нет</div>
      </div>
      <button v-if="wantsNextOffset !== null" type="button" @click="loadMoreWants">
        Показать ещё
      </button>
    </section>

    <!-- EXCHANGE -->
    <section v-show="activeTab === 'exchange'" class="block">
      <h2>Обмен</h2>
      <form class="row" @submit.prevent="createTransaction">
        <select v-model="transactionForm.from_member_id" required>
          <option value="" disabled>Кто платит (получает ресурс) *</option>
          <option v-for="m in members" :key="m.id" :value="m.id">{{ m.name }}</option>
        </select>
        <select v-model="transactionForm.to_member_id" required>
          <option value="" disabled>Кто получает кредиты (даёт ресурс) *</option>
          <option v-for="m in members" :key="m.id" :value="m.id">{{ m.name }}</option>
        </select>
        <input
          v-model="transactionForm.amount"
          placeholder="Сумма в кредитах *"
          type="number"
          step="0.01"
          required
        />
        <input v-model="transactionForm.description" placeholder="Что обменяли" />
        <button type="submit" :disabled="transactionsBusy">Записать обмен</button>
      </form>
      <p v-if="transactionError" class="error">{{ transactionError }}</p>

      <div class="row">
        <select v-model="ledgerMemberId" @change="reloadTransactions">
          <option :value="null">Вся история</option>
          <option v-for="m in members" :key="m.id" :value="m.id">{{ m.name }}</option>
        </select>
      </div>

      <table class="ledger">
        <thead>
          <tr>
            <th>Дата</th>
            <th>От кого</th>
            <th>Кому</th>
            <th>Сумма</th>
            <th>Описание</th>
          </tr>
        </thead>
        <tbody>
          <tr v-for="t in transactions" :key="t.id">
            <td>{{ formatDate(t.created_at) }}</td>
            <td>{{ t.from_member_name }}</td>
            <td>{{ t.to_member_name }}</td>
            <td>{{ t.amount }}</td>
            <td>{{ t.description }}</td>
          </tr>
        </tbody>
      </table>
      <div v-if="!transactions.length && !transactionsBusy" class="empty">
        Обменов пока не было
      </div>
      <button v-if="transactionsNextOffset !== null" type="button" @click="loadMoreTransactions">
        Показать ещё
      </button>
    </section>
  </div>
</template>

<script setup>
import axios from "axios";
import { onMounted, ref } from "vue";

const API_BASE = import.meta.env.VITE_API_URL || "http://localhost:8000/api";
const api = axios.create({ baseURL: API_BASE });

const errorDetail = (err) =>
  err?.response?.data?.detail || err?.message || "Ошибка запроса";

const tabs = [
  { id: "members", label: "Участники" },
  { id: "offers", label: "Предложения" },
  { id: "wants", label: "Запросы" },
  { id: "exchange", label: "Обмен" },
];
const activeTab = ref("members");

// Members
const members = ref([]);
const membersBusy = ref(false);
const membersOffset = ref(0);
const membersNextOffset = ref(null);
const memberSearch = ref("");
const memberError = ref("");
const selectedMemberId = ref(null);
const memberForm = ref({ name: "", contact: "", bio: "", telegram_user_id: "" });

const loadMembers = async (append = false) => {
  membersBusy.value = true;
  try {
    const { data } = await api.get("/lets/members", {
      params: { offset: membersOffset.value, limit: 30, search: memberSearch.value || undefined },
    });
    members.value = append ? [...members.value, ...data.items] : data.items;
    membersNextOffset.value = data.next_offset;
  } catch (err) {
    memberError.value = errorDetail(err);
  } finally {
    membersBusy.value = false;
  }
};
const reloadMembers = () => {
  membersOffset.value = 0;
  loadMembers(false);
};
const loadMoreMembers = () => {
  membersOffset.value = membersNextOffset.value;
  loadMembers(true);
};
const selectMember = (id) => {
  selectedMemberId.value = id;
  ledgerMemberId.value = id;
  reloadTransactions();
};
const createMember = async () => {
  memberError.value = "";
  try {
    await api.post("/lets/members", {
      name: memberForm.value.name.trim(),
      contact: memberForm.value.contact || null,
      bio: memberForm.value.bio || null,
      telegram_user_id: memberForm.value.telegram_user_id
        ? Number(memberForm.value.telegram_user_id)
        : null,
    });
    memberForm.value = { name: "", contact: "", bio: "", telegram_user_id: "" };
    reloadMembers();
  } catch (err) {
    memberError.value = errorDetail(err);
  }
};

// Offers
const offers = ref([]);
const offersBusy = ref(false);
const offersOffset = ref(0);
const offersNextOffset = ref(null);
const offerSearch = ref("");
const offerCategory = ref("");
const offerError = ref("");
const offerForm = ref({ member_id: "", title: "", category: "", price: "", description: "" });

const loadOffers = async (append = false) => {
  offersBusy.value = true;
  try {
    const { data } = await api.get("/lets/offers", {
      params: {
        offset: offersOffset.value,
        limit: 30,
        search: offerSearch.value || undefined,
        category: offerCategory.value || undefined,
      },
    });
    offers.value = append ? [...offers.value, ...data.items] : data.items;
    offersNextOffset.value = data.next_offset;
  } catch (err) {
    offerError.value = errorDetail(err);
  } finally {
    offersBusy.value = false;
  }
};
const reloadOffers = () => {
  offersOffset.value = 0;
  loadOffers(false);
};
const loadMoreOffers = () => {
  offersOffset.value = offersNextOffset.value;
  loadOffers(true);
};
const createOffer = async () => {
  offerError.value = "";
  try {
    await api.post("/lets/offers", {
      member_id: Number(offerForm.value.member_id),
      title: offerForm.value.title.trim(),
      category: offerForm.value.category || null,
      price: offerForm.value.price ? Number(offerForm.value.price) : null,
      description: offerForm.value.description || null,
    });
    offerForm.value = { member_id: "", title: "", category: "", price: "", description: "" };
    reloadOffers();
  } catch (err) {
    offerError.value = errorDetail(err);
  }
};
const removeOffer = async (id) => {
  try {
    await api.delete(`/lets/offers/${id}`);
    reloadOffers();
  } catch (err) {
    offerError.value = errorDetail(err);
  }
};

// Wants
const wants = ref([]);
const wantsBusy = ref(false);
const wantsOffset = ref(0);
const wantsNextOffset = ref(null);
const wantSearch = ref("");
const wantCategory = ref("");
const wantError = ref("");
const wantForm = ref({ member_id: "", title: "", category: "", description: "" });

const loadWants = async (append = false) => {
  wantsBusy.value = true;
  try {
    const { data } = await api.get("/lets/wants", {
      params: {
        offset: wantsOffset.value,
        limit: 30,
        search: wantSearch.value || undefined,
        category: wantCategory.value || undefined,
      },
    });
    wants.value = append ? [...wants.value, ...data.items] : data.items;
    wantsNextOffset.value = data.next_offset;
  } catch (err) {
    wantError.value = errorDetail(err);
  } finally {
    wantsBusy.value = false;
  }
};
const reloadWants = () => {
  wantsOffset.value = 0;
  loadWants(false);
};
const loadMoreWants = () => {
  wantsOffset.value = wantsNextOffset.value;
  loadWants(true);
};
const createWant = async () => {
  wantError.value = "";
  try {
    await api.post("/lets/wants", {
      member_id: Number(wantForm.value.member_id),
      title: wantForm.value.title.trim(),
      category: wantForm.value.category || null,
      description: wantForm.value.description || null,
    });
    wantForm.value = { member_id: "", title: "", category: "", description: "" };
    reloadWants();
  } catch (err) {
    wantError.value = errorDetail(err);
  }
};
const removeWant = async (id) => {
  try {
    await api.delete(`/lets/wants/${id}`);
    reloadWants();
  } catch (err) {
    wantError.value = errorDetail(err);
  }
};

// Transactions
const transactions = ref([]);
const transactionsBusy = ref(false);
const transactionsOffset = ref(0);
const transactionsNextOffset = ref(null);
const transactionError = ref("");
const ledgerMemberId = ref(null);
const transactionForm = ref({
  from_member_id: "",
  to_member_id: "",
  amount: "",
  description: "",
  offer_id: null,
  want_id: null,
});

const loadTransactions = async (append = false) => {
  transactionsBusy.value = true;
  try {
    const { data } = await api.get("/lets/transactions", {
      params: {
        offset: transactionsOffset.value,
        limit: 30,
        member_id: ledgerMemberId.value || undefined,
      },
    });
    transactions.value = append ? [...transactions.value, ...data.items] : data.items;
    transactionsNextOffset.value = data.next_offset;
  } catch (err) {
    transactionError.value = errorDetail(err);
  } finally {
    transactionsBusy.value = false;
  }
};
const reloadTransactions = () => {
  transactionsOffset.value = 0;
  loadTransactions(false);
};
const loadMoreTransactions = () => {
  transactionsOffset.value = transactionsNextOffset.value;
  loadTransactions(true);
};
const startExchange = ({ offer, want }) => {
  activeTab.value = "exchange";
  if (offer) {
    transactionForm.value.to_member_id = offer.member_id;
    transactionForm.value.offer_id = offer.id;
    transactionForm.value.want_id = null;
    transactionForm.value.amount = offer.price || "";
    transactionForm.value.description = offer.title;
  }
  if (want) {
    transactionForm.value.from_member_id = want.member_id;
    transactionForm.value.want_id = want.id;
    transactionForm.value.offer_id = null;
    transactionForm.value.description = want.title;
  }
};
const createTransaction = async () => {
  transactionError.value = "";
  try {
    await api.post("/lets/transactions", {
      from_member_id: Number(transactionForm.value.from_member_id),
      to_member_id: Number(transactionForm.value.to_member_id),
      amount: Number(transactionForm.value.amount),
      description: transactionForm.value.description || null,
      offer_id: transactionForm.value.offer_id,
      want_id: transactionForm.value.want_id,
    });
    transactionForm.value = {
      from_member_id: "",
      to_member_id: "",
      amount: "",
      description: "",
      offer_id: null,
      want_id: null,
    };
    reloadTransactions();
    reloadMembers();
  } catch (err) {
    transactionError.value = errorDetail(err);
  }
};

const formatBalance = (value) => {
  const rounded = Math.round(value * 100) / 100;
  return rounded > 0 ? `+${rounded} кр.` : `${rounded} кр.`;
};
const balanceClass = (value) => {
  if (value > 0) return "positive";
  if (value < 0) return "negative";
  return "zero";
};
const formatDate = (value) => {
  if (!value) return "";
  return new Date(value).toLocaleString();
};

onMounted(() => {
  loadMembers();
  loadOffers();
  loadWants();
  loadTransactions();
});
</script>

<style scoped>
.lets {
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.intro {
  margin: 0;
  font-size: 13px;
  color: #4b5563;
}

.tabs {
  display: flex;
  gap: 6px;
  flex-wrap: wrap;
}

.tab {
  border: 1px solid #e6ecf5;
  background: #ffffff;
  border-radius: 6px;
  padding: 6px 12px;
  cursor: pointer;
  font-size: 13px;
}

.tab.active {
  background: #1f2933;
  color: #ffffff;
  border-color: #1f2933;
}

.block {
  border: 1px solid #e6ecf5;
  border-radius: 8px;
  padding: 12px;
  display: flex;
  flex-direction: column;
  gap: 10px;
  background: #ffffff;
  box-shadow: 0 2px 8px rgba(31, 41, 51, 0.06);
}

.block h2 {
  margin: 0;
  font-size: 16px;
}

.row {
  display: flex;
  gap: 8px;
  flex-wrap: wrap;
}

.row input,
.row select {
  padding: 6px 8px;
  border: 1px solid #d7dee8;
  border-radius: 6px;
  font-size: 13px;
}

.row button {
  border: none;
  border-radius: 6px;
  padding: 6px 14px;
  background: #1f2933;
  color: #ffffff;
  cursor: pointer;
  font-size: 13px;
}

.row button:disabled {
  opacity: 0.6;
  cursor: default;
}

.error {
  color: #c53030;
  font-size: 12px;
  margin: 0;
}

.cards {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.card {
  border: 1px solid #e6ecf5;
  border-radius: 6px;
  padding: 8px 10px;
  cursor: default;
}

.card.selected {
  border-color: #1f2933;
  background: #f6f8fb;
}

.card-title {
  font-weight: 600;
  font-size: 14px;
  display: flex;
  gap: 8px;
  align-items: baseline;
}

.price {
  font-weight: 400;
  color: #4b5563;
  font-size: 12px;
}

.card-meta {
  display: flex;
  gap: 10px;
  font-size: 12px;
  color: #4b5563;
  margin-top: 2px;
}

.tag {
  background: #eef2f7;
  border-radius: 4px;
  padding: 1px 6px;
}

.balance {
  font-weight: 600;
}

.balance.positive {
  color: #2f855a;
}

.balance.negative {
  color: #c53030;
}

.balance.zero {
  color: #6b7280;
}

.card-desc {
  font-size: 13px;
  color: #1f2933;
  margin-top: 4px;
}

.card-actions {
  display: flex;
  gap: 8px;
  margin-top: 6px;
}

.card-actions button {
  border: 1px solid #d7dee8;
  background: #ffffff;
  border-radius: 6px;
  padding: 4px 10px;
  font-size: 12px;
  cursor: pointer;
}

.card-actions button.danger {
  color: #c53030;
  border-color: #f3c6c6;
}

.empty {
  font-size: 13px;
  color: #6b7280;
}

.ledger {
  width: 100%;
  border-collapse: collapse;
  font-size: 13px;
}

.ledger th,
.ledger td {
  text-align: left;
  padding: 6px 8px;
  border-bottom: 1px solid #e6ecf5;
}
</style>
