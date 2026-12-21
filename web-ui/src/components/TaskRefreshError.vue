<script setup lang="ts">
import { NButton } from 'naive-ui'
defineEmits<{ retry: [] }>()
</script>

<template>
  <div role="alert" class="flex items-center gap-3">
    任务状态刷新失败
    <NButton size="small" @click="$emit('retry')">重试</NButton>
  </div>
</template>
