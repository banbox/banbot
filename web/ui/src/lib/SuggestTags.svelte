<script lang="ts">
  import Icon from '$lib/Icon.svelte';
  import * as m from '$lib/paraglide/messages.js';

  let {
    values = $bindable([]),
    items = [],
    allowAny = false,
    placeholder = 'input ...',
    size = 'medium'
  }: {
    values: string[],
    items: string[],
    allowAny?: boolean,
    placeholder?: string,
    size?: 'small' | 'medium' | 'large'
  } = $props();

  let inputValue = $state('');
  let suggestions = $derived(
    items
      .filter(item => 
        item.toLowerCase().includes(inputValue.toLowerCase()) &&
        !values.includes(item)
      )
      .slice(0, 10)
  );
  
  let selectedIndex = $state(-1);
  let showSuggestions = $state(false);

  function handleKeydown(event: KeyboardEvent) {
    if (event.key === 'ArrowDown') {
      event.preventDefault();
      selectedIndex = Math.min(selectedIndex + 1, suggestions.length - 1);
    } else if (event.key === 'ArrowUp') {
      event.preventDefault();
      selectedIndex = Math.max(selectedIndex - 1, -1);
    } else if (event.key === 'Enter') {
      event.preventDefault();
      if (selectedIndex >= 0 && suggestions[selectedIndex]) {
        addTag(suggestions[selectedIndex]);
      } else if (allowAny && inputValue.trim()) {
        addTag(inputValue.trim());
      }
    }
  }

  function handlePaste(event: ClipboardEvent) {
    event.preventDefault();
    const pastedText = event.clipboardData?.getData('text') || '';

    // 使用逗号分割文本
    const tags = pastedText
      .split(',')
      .map(tag => tag.trim())
      .filter(tag => tag !== ''); // 跳过空字符串

    // 添加所有有效的标签
    tags.forEach(tag => {
      if (!values.includes(tag)) {
        values = [...values, tag];
      }
    });

    // 清空输入框
    inputValue = '';
    selectedIndex = -1;
    showSuggestions = false;
  }

  function addTag(tag: string) {
    if (!values.includes(tag)) {
      values = [...values, tag];
    }
    inputValue = '';
    selectedIndex = -1;
    showSuggestions = false;
  }

  function removeTag(tag: string) {
    values = values.filter(t => t !== tag);
  }

  function handleFocus() {
    showSuggestions = true;
  }

  function handleBlur() {
    // 延迟关闭建议列表，以允许点击建议项
    setTimeout(() => {
      showSuggestions = false;
      selectedIndex = -1;
    }, 200);
  }
</script>

<div class="relative w-full">
  <div class="flex flex-wrap items-center gap-1 rounded border border-base-300 bg-base-100 px-2 transition-colors duration-150 hover:border-(--bb-subtle) focus-within:border-primary {size === 'small' ? 'min-h-7 py-0.5' : size === 'medium' ? 'min-h-8 py-1' : 'min-h-10 gap-2 py-1.5'}">
    {#each values as tag}
      <span class="badge badge-soft gap-0.5 pr-0.5 {size === 'large' ? 'badge-md' : 'badge-sm'}">
        <span class="max-w-48 truncate">{tag}</span>
        <button type="button" class="btn btn-ghost btn-xs btn-square size-4 min-h-0" aria-label="{m.remove()} {tag}" onclick={() => removeTag(tag)}>
          <Icon name="x" class="size-3" />
        </button>
      </span>
    {/each}

    <input
      type="text"
      class="min-w-[7.5rem] flex-1 border-none bg-transparent focus:outline-none {size === 'large' ? 'text-sm' : 'text-[0.8125rem]'}"
      bind:value={inputValue}
      onkeydown={handleKeydown}
      onfocus={handleFocus}
      onblur={handleBlur}
      onpaste={handlePaste}
      placeholder={placeholder}
    />
  </div>

  {#if showSuggestions && (suggestions.length > 0 || (allowAny && inputValue))}
    <div class="dropdown-content absolute z-50 mt-1 max-h-64 w-full overflow-y-auto rounded-md bg-base-100">
      <ul class="menu menu-sm w-full p-1">
        {#each suggestions as suggestion, index}
          <li class="w-full">
            <button type="button"
              class={index === selectedIndex ? 'bg-(--bb-selected)' : ''}
              onmousedown={() => addTag(suggestion)}
              onmouseover={() => selectedIndex = index}
              onfocus={() => selectedIndex = index}
            >
              {suggestion}
            </button>
          </li>
        {/each}
        {#if allowAny && inputValue && !suggestions.includes(inputValue)}
          <li class="w-full">
            <button type="button"
              class={selectedIndex === suggestions.length ? 'bg-(--bb-selected)' : ''}
              onmousedown={() => addTag(inputValue)}
              onmouseover={() => selectedIndex = suggestions.length}
              onfocus={() => selectedIndex = suggestions.length}
            >
              {inputValue}
            </button>
          </li>
        {/if}
      </ul>
    </div>
  {/if}
</div>
